//! The claims through which a unit of a branch-keyed entity takes over the keys a previous
//! partition count placed in another unit of the same entity.
//!
//! Layer: data plane.
//!
//! - **Owns.** A claimant unit's catalog of the keys other units hold for it, what it parks for a
//!   key while that key is unresolved or claimed (the key's input itself, or a mark that the input
//!   waits elsewhere), the bound on what it parks, which claims are in flight and what a failed step
//!   waits for before it is taken again; the requests a claimant sends to the owner of a holding
//!   unit (a release, a forget, a catalog page), which interconnect request carries each, which keys
//!   one forget names, that a forget is asked for only while the claimant's replicas have those
//!   keys, a holder's question whether its claimant has a key, and how each request fails; and
//!   naming where a claimed key's state came from.
//! - **Depends on.** Branch keys, execution-unit identity, the partition epoch an execution plan
//!   carries, where the copies of a key lie, the installed revision's unit owners, the owners the
//!   installed partition services name, which of these owners are lost, where a released copy
//!   belongs by the partitions' branch tables, their confirmation where they do not tell of a
//!   branch that a unit takes over, which replicas of the claimant's unit confirmed what it took
//!   over, and the interconnect claim exchange.
//! - **Must not know.** Plexus text, consensus, transaction planning, how a key's state is stored
//!   or transferred, or when a transition retires.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a claimant reads its catalog once per transition and asks a holder to release \
                  and to forget a key once each, again only once what ended a failed attempt \
                  arrived; a holder asks about a key only for a record that needs it"
    )
)]

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use error_stack::{Report, ResultExt as _};
use indexmap::IndexMap;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::Executor;
use nervix_interconnect::{
    BranchClaimRequest, InterconnectRequest, KeyTakeover, PartitionCatalogKey,
    PartitionCatalogStatus, PartitionClaimOutcome, PartitionClaimSubject,
    PartitionForgetConfirmation, PartitionKeyTakeover, PartitionReleaseTime,
    PartitionTransitionAnswer, PartitionTransitionRequest, PartitionTransitionResponse,
    ProcessorClaimRequest, ProcessorForgetRequest, RemoteOperationFailure, RequestError, RetryEnd,
    StateClaimRequest,
};
use nervix_models::{
    BranchKeyFingerprint, ClusterNodeName, DomainName, DomainNodeUnitRef, InheritedPartitionOrigin,
    ModelKind, NodeRef, ParametrizerName, PartitionEpochNumber, Unit,
};
use nervix_primitives::sync::{CancellationToken, watch};
use tracing::debug;

use super::{
    BranchKey, BranchScope, RelayPartitioning, RemoteDispatcher, Runtime, StateIdentityError,
    branch_key::BranchKeyPageBudget,
    lost_owners::AwaitedOwners,
    parametrizer_partition::copy_home::HeldCopy,
    partition_holdings::PartitionHoldingsQuestion,
    remote_unit_watch::RemoteUnitWait,
    state_replication::{HeldBy, TakenOver, WhileMissing},
};
use crate::registry::{ExecutionNode, NodePartitionTransition};

mod key_location;

pub(super) use key_location::LocatedKey;

#[cfg(test)]
#[path = "partition_claims_replaced_state_tests.rs"]
mod replaced_state_tests;
#[cfg(all(test, feature = "shuttle"))]
#[path = "partition_claims_shuttle_tests.rs"]
mod shuttle_tests;
#[cfg(test)]
#[path = "partition_claims_tests.rs"]
mod tests;

/// The partition transition one unit of a branch-keyed processor executes in, as its plan carries
/// it: present only while keys placed under the parametrizer's previous count or an earlier one
/// may lie outside their partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct UnitPartitionTransition {
    pub(super) parametrizer: ParametrizerName,
    pub(super) epoch: PartitionEpochNumber,
    /// How the current count places keys.
    pub(super) current: RelayPartitioning,
    /// How the previous count placed them.
    pub(super) previous: RelayPartitioning,
    /// The units beyond the current count's that this node stays scheduled as for keys placed
    /// under the previous count or an earlier one.
    pub(super) holding: BTreeSet<Unit>,
    /// The unit this execution is.
    pub(super) unit: Unit,
}

impl UnitPartitionTransition {
    /// The transition `unit` of `node` executes in, while its parametrizer is in one.
    pub(super) fn of(node: &ExecutionNode, unit: Unit) -> Option<Self> {
        let transition = node.partition_transition.as_ref()?;
        let current = RelayPartitioning::of(node.resolved_parametrization.as_ref());
        Some(Self::for_unit(transition, current, unit))
    }

    /// Resolves this unit's part from the transition and current layout in the same revision.
    pub(super) fn for_unit(
        transition: &NodePartitionTransition,
        current: RelayPartitioning,
        unit: Unit,
    ) -> Self {
        Self {
            parametrizer: transition.parametrizer.clone(),
            epoch: transition.epoch,
            current,
            previous: RelayPartitioning::of_partitions(transition.previous),
            holding: transition.holding.iter().copied().collect(),
            unit,
        }
    }

    /// Every unit that may still hold a branch during this transition: the current count's units,
    /// the previous count's units, and any holding unit kept from an earlier layout.
    pub(super) fn units(&self) -> BTreeSet<Unit> {
        let mut units = BTreeSet::new();
        units.extend(self.current.units());
        units.extend(self.previous.units());
        units.extend(self.holding.iter().copied());
        units
    }

    /// Whether this unit holds `key` outside its partition under the current count.
    pub(super) fn misplaces(&self, key: &Option<BranchKey>) -> bool {
        if self.needs_key_lookup() {
            return key.is_some();
        }
        // A key no unit owns is no unit's to claim.
        self.current.places_outside(self.unit, key)
    }

    /// The unit the current count places `key` in.
    pub(super) fn target_of(&self, key: &Option<BranchKey>) -> Option<KeyPartitionTarget> {
        if self.needs_key_lookup() {
            return key.as_ref().map(|_| KeyPartitionTarget::Unknown);
        }
        self.current
            .unit_of(key)
            .ok()
            .map(KeyPartitionTarget::Known)
    }

    pub(super) fn needs_key_lookup(&self) -> bool {
        self.current.is_inherited() || self.previous.is_inherited()
    }

    /// The units of the previous count and any earlier holding units other than this one: every
    /// unit that may hold a key this unit owns now, and so every unit this unit reads its catalog
    /// from.
    pub(super) fn catalog_peers(&self) -> Vec<Unit> {
        let mut peers = BTreeSet::new();
        peers.extend(self.previous.units());
        peers.extend(self.holding.iter().copied());
        peers.remove(&self.unit);
        peers.into_iter().collect()
    }

    /// This unit and every other one that a branch of its partition can come from. A branch that
    /// belongs to another of them comes from none beyond them either.
    pub(super) fn units_moving_here(&self) -> BTreeSet<Unit> {
        if self.needs_key_lookup() {
            return self.units();
        }
        let mut units = BTreeSet::from([self.unit]);
        for unit in self.previous.units() {
            if self.previous.may_move(unit, self.current, self.unit) {
                units.insert(unit);
            }
        }
        units
    }

    /// Whether the current count schedules this unit, rather than keeping it only because the
    /// previous count or an earlier one placed keys in it.
    pub(super) fn is_current_unit(&self) -> bool {
        self.current.units().contains(&self.unit)
    }

    /// Whether the previous count or an earlier retained layout placed keys in this unit, so other
    /// units may claim some of them and ask it to forget them.
    #[cfg(test)]
    pub(super) fn is_previous_unit(&self) -> bool {
        self.previous.units().contains(&self.unit) || self.holding.contains(&self.unit)
    }
    /// Whether the previous count placed `key` in another unit, so it may still lie there.
    pub(super) fn may_lie_elsewhere(&self, key: &Option<BranchKey>) -> bool {
        if self.needs_key_lookup() {
            return key.is_some();
        }
        self.previous.places_outside(self.unit, key)
    }

    /// Whether the change of the count moves `key` to this unit, which claims it from the unit the
    /// previous count placed it in. No count tells this for a key of an inherited parametrizer.
    pub(super) fn moves_here(&self, key: &Option<BranchKey>) -> bool {
        !self.misplaces(key) && self.may_lie_elsewhere(key)
    }

    /// Whether a list that names `key` was stored before this unit can have claimed the key, which
    /// the change of the count moves here. `stored_during` is the transition the unit took part in
    /// as it stored the list.
    ///
    /// The unit stores a list during this transition once it claimed the key. An older one names
    /// the key only because the unit had it before an earlier change. The key's newest state then
    /// lies in the unit that the previous count placed the key in, which forgets it only once every
    /// replica of this unit has a list that names the claimed key.
    pub(super) fn is_listed_before_its_claim(
        &self,
        key: &Option<BranchKey>,
        stored_during: Option<PartitionEpochNumber>,
    ) -> bool {
        stored_during != Some(self.epoch) && self.moves_here(key)
    }

    /// Whether the handle `key` by itself shows that the key belongs to this unit in the epoch. A
    /// count that computes a key's place does so from any handle of the key. Where the external
    /// producer decides it, only the handle of a record from this epoch tells.
    pub(super) fn shows_place_here(&self, key: &BranchKey) -> bool {
        if self.current.is_inherited() {
            match key.inherited_origin() {
                Some(origin) if origin.epoch == self.epoch => {}
                Some(_) | None => return false,
            }
        }
        self.current.unit_of(&Some(key.clone())).ok() == Some(self.unit)
    }
}

/// Where a key goes that a unit holds outside its partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum KeyPartitionTarget {
    /// The unit the current count places the key in.
    Known(Unit),
    /// Only the external producer knows, so the key's next record shows it.
    Unknown,
    /// A parametrizer's partition gave the key to the one that had a record of it.
    Given(GivenKey),
}

impl KeyPartitionTarget {
    /// The unit that takes the key over, where that is known.
    pub(super) fn claimant(self) -> Option<Unit> {
        match self {
            Self::Known(unit) => Some(unit),
            Self::Given(given) => Some(given.claimant),
            Self::Unknown => None,
        }
    }
}

/// Whom a parametrizer's partition gave a key to, and for which record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct GivenKey {
    pub(super) claimant: Unit,
    /// Where the record came from that the claimant asked for the key with. A claimant whose claim
    /// ended early learns from it that the key belongs there. Absent where the count computes the
    /// key's place, which needs no record.
    pub(super) asked_for: Option<InheritedPartitionOrigin>,
}

/// What a claimant knows about where the keys it owns now lie, as far as its catalog was read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ClaimCatalog {
    /// Resolve only keys with parked demand. The external publisher has no declared hash function.
    Lookup,
    /// No catalog read has begun.
    Unread,
    /// The catalog is being read from every peer unit.
    Reading,
    /// Every peer unit answered: the key fingerprints each holds that land in this unit.
    Read(
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        BTreeMap<BranchKeyFingerprint, CatalogHolder>,
    ),
}

/// Which unit still counts a key, and whether it still has a copy to release.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CatalogHolder {
    pub(super) holder: Unit,
    pub(super) status: PartitionCatalogStatus,
}

#[cfg(test)]
impl From<Unit> for CatalogHolder {
    fn from(holder: Unit) -> Self {
        Self {
            holder,
            status: PartitionCatalogStatus::Claimable,
        }
    }
}

/// How a claimant proceeds with one input for a key it does not hold.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum ClaimAdmission<I> {
    /// No unit holds the key: it begins here, with this input.
    Begin(I),
    /// The input waits for the key to be resolved; the claimant starts the work `start` names.
    Parked { start: ClaimStart },
}

/// The asynchronous work a parked input requires the claimant to start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ClaimStart {
    Locate,
    /// Nothing new: the catalog read or the key's claim is already in flight.
    Nothing,
    /// Read the catalog from every peer unit.
    CatalogRead,
    /// Claim the key from the unit that holds it.
    Claim {
        holder: Unit,
    },
}

/// A key the catalog read resolved, with the input it parked.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum CatalogResolution<I> {
    /// The key begins here; its parked input runs in arrival order.
    Begin { key: BranchKey, inputs: VecDeque<I> },
    /// The key is claimed from `holder`; its input stays parked.
    Claim { key: BranchKey, holder: Unit },
}

/// One key another unit holds that the current count places in a claimant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CatalogedKey {
    pub(super) key: BranchKey,
    pub(super) holder: Unit,
}

/// A cataloged key and the state of its former holder's copy.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ReadCatalogKey {
    cataloged: CatalogedKey,
    status: PartitionCatalogStatus,
}

/// The keys that other units hold for one claimant, by fingerprint: every such key its catalog read
/// found, or some that it took over and that their holders still have.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct ReadCatalog {
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    keys: BTreeMap<BranchKeyFingerprint, ReadCatalogKey>,
}

impl ReadCatalog {
    pub(super) fn insert(&mut self, fingerprint: BranchKeyFingerprint, key: CatalogedKey) {
        self.insert_with_status(fingerprint, key, PartitionCatalogStatus::Claimable);
    }

    pub(super) fn insert_with_status(
        &mut self,
        fingerprint: BranchKeyFingerprint,
        key: CatalogedKey,
        status: PartitionCatalogStatus,
    ) {
        self.keys.insert(
            fingerprint,
            ReadCatalogKey {
                cataloged: key,
                status,
            },
        );
    }

    /// The unit still counting each key and whether it has a copy to release, by fingerprint.
    pub(super) fn holders(&self) -> BTreeMap<BranchKeyFingerprint, CatalogHolder> {
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let mut holders = BTreeMap::new();
        for (fingerprint, entry) in &self.keys {
            holders.insert(
                *fingerprint,
                CatalogHolder {
                    holder: entry.cataloged.holder,
                    status: entry.status,
                },
            );
        }
        holders
    }

    /// Whether it names no key.
    pub(super) fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    /// How many keys it names.
    pub(super) fn len(&self) -> usize {
        self.keys.len()
    }

    /// Every key the catalog names, in fingerprint order.
    pub(super) fn keys(&self) -> impl Iterator<Item = &BranchKey> {
        self.keys.values().map(|entry| &entry.cataloged.key)
    }

    /// Keys whose former holder has removed its local copy but still needs its assigned replicas
    /// to confirm that removal. A restored claimant that still holds one can resume the forget.
    pub(super) fn pending_removals(&self) -> impl Iterator<Item = &CatalogedKey> {
        self.keys.values().filter_map(|entry| {
            (entry.status == PartitionCatalogStatus::AwaitingReplicaRemoval)
                .then_some(&entry.cataloged)
        })
    }

    /// Every key the catalog names with the unit that holds it, in fingerprint order.
    pub(super) fn into_keys(self) -> Vec<CatalogedKey> {
        self.keys
            .into_values()
            .map(|entry| entry.cataloged)
            .collect()
    }
}

#[cfg(test)]
impl ReadCatalog {
    /// The catalog a read that every peer answered returns when the peers hold `keys`.
    pub(super) fn naming(keys: impl IntoIterator<Item = CatalogedKey>) -> Self {
        let mut catalog = Self::default();
        for cataloged in keys {
            catalog.insert(cataloged.key.fingerprint(), cataloged);
        }
        catalog
    }
}

/// What one claimant unit parks for the keys it is resolving or claiming, bounded by a count of
/// parked inputs.
///
/// A materialized relay's unit parks the batches themselves. Once the bound is reached it stops
/// taking input, so its relay holds the rest back, until a resolution releases what it parked. A
/// processor's unit parks one mark for each key, and the key's batches stay unread in the unit's
/// relays. Once the bound is reached it looks for no further key, until a resolution releases one.
///
/// Input of a key that is still being resolved or claimed fills `capacity`. A claimant can keep the
/// input of a key parked for a moment after its claim installed the key's state, until it has
/// recorded that. Such input gives its place back at once, so the unit goes on taking its other
/// keys' input, and the unit stops only once more than `capacity` of it waits. Both kinds together
/// never exceed twice `capacity`.
pub(super) struct PartitionClaimant<I> {
    catalog: ClaimCatalog,
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    parked: IndexMap<BranchKey, VecDeque<I>, ahash::RandomState>,
    parked_inputs: usize,
    /// How many of the parked inputs belong to keys whose claims installed their state here.
    installed_inputs: usize,
    capacity: usize,
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    claiming: IndexMap<BranchKey, Unit, ahash::RandomState>,
}

impl<I> PartitionClaimant<I> {
    /// A claimant that parks at most `capacity` inputs, at least one, for the keys it is resolving
    /// or claiming.
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            catalog: ClaimCatalog::Unread,
            parked: IndexMap::default(),
            parked_inputs: 0,
            installed_inputs: 0,
            capacity: capacity.max(1),
            claiming: IndexMap::default(),
        }
    }

    pub(super) fn for_transition(capacity: usize, transition: &UnitPartitionTransition) -> Self {
        let mut claimant = Self::new(capacity);
        if transition.needs_key_lookup() {
            claimant.catalog = ClaimCatalog::Lookup;
        }
        claimant
    }

    pub(super) fn located(&mut self, key: BranchKey, holder: Option<Unit>) -> CatalogResolution<I> {
        match holder {
            Some(holder) => {
                self.claiming.insert(key.clone(), holder);
                CatalogResolution::Claim { key, holder }
            }
            None => {
                // The claim of an offered key is in flight from the offer on.
                self.claiming.shift_remove(&key);
                let inputs = self.release(&key);
                CatalogResolution::Begin { key, inputs }
            }
        }
    }

    /// Begins the claim of `key`, which `holder` offered while no input of the key waits here. The
    /// key's input parks behind the claim from now on.
    pub(super) fn claim_offered(&mut self, key: BranchKey, holder: Unit) {
        self.claiming.insert(key, holder);
    }

    /// Gives up the claim of an offered key whose input never came, which leaves the key in its
    /// holder. The key's first input claims it again.
    pub(super) fn abandon_offered(&mut self, key: &BranchKey) {
        self.claiming.shift_remove(key);
    }

    /// Takes the input parked for every key `selects` names, for a unit that answers it before the
    /// keys settle. Each key keeps its place here without input and settles like one that a
    /// statement asked for. `installed` says whether the claim of a key installed its state here.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the owner's predicates read only its own branch registry and the keys it is \
                      given, which it holds exclusively"
        )
    )]
    pub(super) fn take_parked(
        &mut self,
        selects: impl Fn(&BranchKey) -> bool,
        installed: impl Fn(&BranchKey) -> bool,
    ) -> Vec<I> {
        let mut taken = Vec::new();
        for (key, waiting) in &mut self.parked {
            if !selects(key) {
                continue;
            }
            let inputs = std::mem::take(waiting);
            if installed(key) {
                let counted = self.installed_inputs.min(inputs.len());
                self.installed_inputs = self
                    .installed_inputs
                    .checked_sub(counted)
                    .verified("the line above takes no more than the whole count");
            }
            taken.extend(inputs);
        }
        self.parked_inputs = self
            .parked_inputs
            .checked_sub(taken.len())
            .verified("the parked count includes every input a key parked");
        // Input of a key that the unit installed and lost again can still count as installed.
        self.installed_inputs = self.installed_inputs.min(self.parked_inputs);
        taken
    }

    /// Settles every claim whose key `installed` says has its state here while no input of the key
    /// waits, and returns the keys with the units they came from.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the owner's predicate reads only its own branch registry, \
                                   which it holds exclusively")
    )]
    pub(super) fn settle_unawaited(
        &mut self,
        installed: impl Fn(&BranchKey) -> bool,
    ) -> ReadCatalog {
        let Self {
            catalog,
            parked,
            claiming,
            ..
        } = self;
        let mut settled = ReadCatalog::default();
        claiming.retain(|key, holder| {
            if parked.contains_key(key) || !installed(key) {
                return true;
            }
            let fingerprint = key.fingerprint();
            if let ClaimCatalog::Read(holders) = catalog {
                holders.remove(&fingerprint);
            }
            settled.insert(
                fingerprint,
                CatalogedKey {
                    key: key.clone(),
                    holder: *holder,
                },
            );
            false
        });
        settled
    }

    /// Whether the claimant holds as much parked input as its bounds allow.
    pub(super) fn is_full(&self) -> bool {
        let unresolved = self
            .parked_inputs
            .checked_sub(self.installed_inputs)
            .verified("every input counted for an installed key is a parked one");
        unresolved >= self.capacity || self.installed_inputs > self.capacity
    }

    /// How many claims this claimant has in flight.
    pub(super) fn claiming(&self) -> usize {
        self.claiming.len()
    }

    /// How many keys have input parked here, waiting for the key to be found or claimed. It changes
    /// when a key's first input parks and when its input is released, never for a further input of
    /// a key that already waits.
    pub(super) fn waiting(&self) -> usize {
        self.parked.len()
    }

    /// Whether the claimant parks input for `key`, so a further input for it must wait behind it.
    pub(super) fn is_parked(&self, key: &BranchKey) -> bool {
        self.parked.contains_key(key)
    }

    /// Whether the claimant is finding or claiming `key`, so where the key's state is settles soon.
    pub(super) fn is_moving(&self, key: &BranchKey) -> bool {
        self.parked.contains_key(key) || self.claiming.contains_key(key)
    }

    /// Whether the claimant is finding or claiming a key with `fingerprint`.
    pub(super) fn is_moving_fingerprint(&self, fingerprint: BranchKeyFingerprint) -> bool {
        self.parked
            .keys()
            .any(|key| key.fingerprint() == fingerprint)
            || self
                .claiming
                .keys()
                .any(|key| key.fingerprint() == fingerprint)
    }

    /// Decides what one input for `key`, a key this unit does not hold, does next.
    pub(super) fn admit(&mut self, key: BranchKey, input: I) -> ClaimAdmission<I> {
        let Some(start) = self.resolve(&key) else {
            return ClaimAdmission::Begin(input);
        };
        self.park(key, input);
        ClaimAdmission::Parked { start }
    }

    /// Asks for the state of `key` without an input, for a statement that changes it or for the
    /// unit that holds it. The key then waits as one with parked input does, until it is found or
    /// claimed. Returns the work to start, or nothing when no unit holds the key.
    pub(super) fn demand(&mut self, key: BranchKey) -> Option<ClaimStart> {
        let start = self.resolve(&key)?;
        self.await_claim(key);
        Some(start)
    }

    /// Has `key`, whose claim is in flight, wait for the claim as a key with parked input does.
    pub(super) fn await_claim(&mut self, key: BranchKey) {
        self.parked.entry(key).or_default();
    }

    /// What it takes to settle `key`, or nothing when no unit holds it.
    fn resolve(&mut self, key: &BranchKey) -> Option<ClaimStart> {
        // A key with parked input, or with a claim in flight, settles all of its input at once.
        if self.is_moving(key) {
            return Some(ClaimStart::Nothing);
        }
        let start = match &self.catalog {
            ClaimCatalog::Lookup => ClaimStart::Locate,
            ClaimCatalog::Unread => {
                self.catalog = ClaimCatalog::Reading;
                ClaimStart::CatalogRead
            }
            ClaimCatalog::Reading => ClaimStart::Nothing,
            ClaimCatalog::Read(holders) => {
                let listed = holders.get(&key.fingerprint())?;
                if listed.status == PartitionCatalogStatus::AwaitingReplicaRemoval {
                    return None;
                }
                let holder = listed.holder;
                self.claiming.insert(key.clone(), holder);
                ClaimStart::Claim { holder }
            }
        };
        Some(start)
    }

    fn park(&mut self, key: BranchKey, input: I) {
        self.parked.entry(key).or_default().push_back(input);
        self.parked_inputs = self
            .parked_inputs
            .checked_add(1)
            .assured("every parked input occupies memory, so fewer than usize::MAX are parked");
    }

    /// Records the catalog every peer unit answered, and resolves every key parked while it was
    /// read, in the order their first input arrived.
    pub(super) fn catalog_read(
        &mut self,
        holders: BTreeMap<BranchKeyFingerprint, CatalogHolder>,
    ) -> Vec<CatalogResolution<I>> {
        let mut resolutions = Vec::new();
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let mut waiting = Vec::new();
        for key in self.parked.keys() {
            if !self.claiming.contains_key(key) {
                waiting.push(key.clone());
            }
        }
        for key in waiting {
            match holders.get(&key.fingerprint()) {
                Some(listed) if listed.status == PartitionCatalogStatus::Claimable => {
                    let holder = listed.holder;
                    self.claiming.insert(key.clone(), holder);
                    resolutions.push(CatalogResolution::Claim { key, holder });
                }
                Some(_) | None => {
                    let inputs = self.release(&key);
                    resolutions.push(CatalogResolution::Begin { key, inputs });
                }
            }
        }
        self.catalog = ClaimCatalog::Read(holders);
        resolutions
    }

    /// The catalog read failed: the next input for an unresolved key reads it again.
    pub(super) fn catalog_failed(&mut self) -> bool {
        if let ClaimCatalog::Reading = self.catalog {
            self.catalog = ClaimCatalog::Unread;
            return true;
        }
        false
    }

    /// Begins reading the catalog before any input asks for it, for a claimant that claims every
    /// key its catalog names or that may still owe a holder a forget. A read that fails waits for
    /// what can end its failure on its own, so nothing starts it again. Returns whether a read is
    /// to start.
    pub(super) fn start_catalog_read(&mut self) -> bool {
        if let ClaimCatalog::Unread = self.catalog {
            self.catalog = ClaimCatalog::Reading;
            return true;
        }
        false
    }

    /// Begins the claim of `key` from `holder`, a key the read catalog still names, unless a claim
    /// of it is in flight already. Returns whether the claim began.
    pub(super) fn begin_claim(&mut self, key: &BranchKey, holder: Unit) -> bool {
        let listed = match &self.catalog {
            ClaimCatalog::Read(holders) => holders
                .get(&key.fingerprint())
                .is_some_and(|entry| entry.status == PartitionCatalogStatus::Claimable),
            ClaimCatalog::Lookup | ClaimCatalog::Unread | ClaimCatalog::Reading => false,
        };
        if !listed || self.claiming.contains_key(key) {
            return false;
        }
        self.claiming.insert(key.clone(), holder);
        true
    }

    /// Whether the catalog was read, so this claimant knows every key another unit holds for it.
    pub(super) fn has_read_catalog(&self) -> bool {
        match &self.catalog {
            ClaimCatalog::Read(_) => true,
            ClaimCatalog::Lookup | ClaimCatalog::Unread | ClaimCatalog::Reading => false,
        }
    }

    /// The unit the read catalog names as the holder of `key`, unless a claim of the key is in
    /// flight: that claim settles with its holder itself.
    pub(super) fn unclaimed_holder(&self, key: &BranchKey) -> Option<Unit> {
        let ClaimCatalog::Read(holders) = &self.catalog else {
            return None;
        };
        if self.claiming.contains_key(key) {
            return None;
        }
        holders.get(&key.fingerprint()).map(|entry| entry.holder)
    }

    /// Takes `key` out of the read catalog, once no unit keeps it for this one any more.
    pub(super) fn drop_holder(&mut self, key: &BranchKey) {
        if let ClaimCatalog::Read(holders) = &mut self.catalog {
            holders.remove(&key.fingerprint());
        }
    }

    /// The claim of `key` settled, with or without state from its holder: the key begins or
    /// resumes here, and the input it parked runs in arrival order.
    pub(super) fn claim_settled(&mut self, key: &BranchKey) -> VecDeque<I> {
        self.claiming.shift_remove(key);
        self.drop_holder(key);
        self.release(key)
    }

    /// The claim of `key` found that its holder has the key no more. Its input stays parked until
    /// [`Self::located`] has settled where the key lies instead.
    pub(super) fn claim_lost(&mut self, key: &BranchKey) {
        self.claiming.shift_remove(key);
        self.drop_holder(key);
    }

    /// The claim of `key` installed the key's state here. The input it parked now waits only until
    /// the unit has recorded that, and no longer takes the place of input whose key is still being
    /// resolved or claimed. [`Self::installed_claim_settled`] releases it.
    pub(super) fn claim_installed(&mut self, key: &BranchKey) {
        if let Some(inputs) = self.parked.get(key) {
            self.installed_inputs = self
                .installed_inputs
                .checked_add(inputs.len())
                .assured("every parked input occupies memory, so fewer than usize::MAX are parked");
        }
    }

    /// Parks an input of `key`, whose claim installed the key's state before any input of it came,
    /// as the claim of an offered key can. It waits only until the unit has recorded that, so it
    /// takes no place of input whose key is still being resolved or claimed.
    pub(super) fn park_installed(&mut self, key: BranchKey, input: I) {
        self.park(key, input);
        self.installed_inputs = self
            .installed_inputs
            .checked_add(1)
            .assured("every parked input occupies memory, so fewer than usize::MAX are parked");
    }

    /// The claim of `key`, which [`Self::claim_installed`] was told of, settled: the input it
    /// parked runs in arrival order.
    pub(super) fn installed_claim_settled(&mut self, key: &BranchKey) -> VecDeque<I> {
        let inputs = self.claim_settled(key);
        // Input that parked after the unit lost the key again was not counted as installed.
        let counted = self.installed_inputs.min(inputs.len());
        self.installed_inputs = self
            .installed_inputs
            .checked_sub(counted)
            .verified("the line above takes no more than the whole count");
        inputs
    }

    /// Gives up finding or claiming `key`, because the owner of a unit that has to take part is
    /// lost. The key's state stays with its holder, which a read catalog goes on naming, so the next
    /// input of the key asks again and nothing of the key begins here without that state. Returns
    /// the input the key parked, which the caller refuses.
    pub(super) fn claim_abandoned(&mut self, key: &BranchKey) -> VecDeque<I> {
        self.claiming.shift_remove(key);
        self.release(key)
    }

    /// Gives up every key that waits for the catalog, because the owner of a peer unit is lost, and
    /// returns the input they parked, in the order each key's first input arrived. The next input of
    /// an unresolved key reads the catalog again.
    pub(super) fn catalog_abandoned(&mut self) -> VecDeque<I> {
        self.catalog_failed();
        let Self {
            parked, claiming, ..
        } = self;
        let mut abandoned = VecDeque::new();
        parked.retain(|key, inputs| {
            if claiming.contains_key(key) {
                return true;
            }
            abandoned.append(inputs);
            false
        });
        self.parked_inputs = self
            .parked_inputs
            .checked_sub(abandoned.len())
            .verified("the parked count includes every input a key parked");
        abandoned
    }

    /// The holder that a key in flight is claimed from, while its claim runs.
    pub(super) fn claim_holder(&self, key: &BranchKey) -> Option<Unit> {
        self.claiming.get(key).copied()
    }

    /// Whether a claim is in flight whose key satisfies `matches`.
    pub(super) fn claims_any(&self, matches: impl Fn(&BranchKey) -> bool) -> bool {
        self.claiming.keys().any(matches)
    }

    /// Takes a claim still in flight, for a unit that ends its claims one by one. The input its key
    /// parked stays until [`Self::claim_settled`] releases it or [`Self::drain_parked`] ends it.
    pub(super) fn end_claim(&mut self) -> Option<CatalogedKey> {
        let (key, holder) = self.claiming.pop()?;
        Some(CatalogedKey { key, holder })
    }

    /// Every input this claimant parked, for a unit that ends its claims before they settle, as a
    /// teardown or a retired transition does, in the order each key's first input arrived.
    pub(super) fn drain_parked(&mut self) -> Vec<(BranchKey, VecDeque<I>)> {
        self.claiming.clear();
        self.parked_inputs = 0;
        self.installed_inputs = 0;
        self.parked.drain(..).collect()
    }

    fn release(&mut self, key: &BranchKey) -> VecDeque<I> {
        let inputs = self.parked.shift_remove(key).unwrap_or_default();
        self.parked_inputs = self
            .parked_inputs
            .checked_sub(inputs.len())
            .verified("the parked count includes every input a key parked");
        inputs
    }
}

impl From<&BranchKey> for PartitionCatalogKey {
    /// `key` as a catalog page or a forget names it.
    fn from(key: &BranchKey) -> Self {
        Self {
            fingerprint: key.fingerprint(),
            key: BranchKey::to_remote_key(&Some(key.clone())),
        }
    }
}

/// The keys one request asks a holding unit to forget. The holder confirms them all together, so a
/// request that fails is sent again whole.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct ForgetPage {
    pub(super) holder: Unit,
    keys: Vec<PartitionCatalogKey>,
}

impl ForgetPage {
    /// The request that asks `holder` to forget `key` alone.
    pub(super) fn of(key: &BranchKey, holder: Unit) -> Self {
        Self {
            holder,
            keys: vec![PartitionCatalogKey::from(key)],
        }
    }

    /// The keys the request names, as the unit that asks holds them.
    pub(super) fn keys(&self) -> impl Iterator<Item = Option<BranchKey>> {
        self.keys.iter().map(|named| {
            BranchKey::from_remote_key(named.key.clone())
                .assured("a request names each key in the form a branch key gave it")
        })
    }
}

impl std::fmt::Display for ForgetPage {
    /// The holder and how many keys, with the first one's fingerprint: a request can name more than
    /// a log line should.
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let first = self.keys.first().assured("a request names a key at least");
        write!(
            formatter,
            "{} keys of {:?}, the first {}",
            self.keys.len(),
            self.holder,
            first.fingerprint
        )
    }
}

/// The requests that ask the holders of many keys to forget them: as few as their size allows, so
/// that one save of a holder can serve all the keys of a request.
pub(super) struct ForgetPages {
    /// The most bytes one request may take.
    frame_bytes: u64,
    /// The request each holder's next key joins while it has room.
    open: BTreeMap<Unit, OpenForgetPage>,
    full: Vec<ForgetPage>,
}

struct OpenForgetPage {
    keys: Vec<PartitionCatalogKey>,
    budget: BranchKeyPageBudget,
}

impl ForgetPages {
    /// No request yet, for requests as large as `executor` lets one be.
    pub(super) fn new(executor: &Executor) -> Self {
        Self {
            frame_bytes: PartitionTransitionRequest::CLASS.payload_limit(executor),
            open: BTreeMap::new(),
            full: Vec::new(),
        }
    }

    /// Adds `key`, which `holder` is asked to forget.
    pub(super) fn add(&mut self, key: &BranchKey, holder: Unit) {
        let named = PartitionCatalogKey::from(key);
        if let Some(open) = self.open.get_mut(&holder)
            && open.budget.include(Some(key), open.keys.len())
        {
            open.keys.push(named);
            return;
        }
        let mut budget =
            BranchKeyPageBudget::new(self.frame_bytes, size_of::<PartitionCatalogKey>());
        // A request takes its first key whatever its size.
        budget.include(Some(key), 0);
        let opened = OpenForgetPage {
            keys: vec![named],
            budget,
        };
        if let Some(full) = self.open.insert(holder, opened) {
            self.full.push(ForgetPage {
                holder,
                keys: full.keys,
            });
        }
    }

    /// Every request, each of which names a key at least.
    pub(super) fn into_pages(self) -> Vec<ForgetPage> {
        let mut pages = self.full;
        for (holder, open) in self.open {
            pages.push(ForgetPage {
                holder,
                keys: open.keys,
            });
        }
        pages
    }
}

/// What came of asking a holder to forget keys that the replicas of the claimant's unit had.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ForgetOutcome {
    /// The holder stored that it gave the keys away.
    Forgotten,
    /// The holder was not asked. The claimant's unit has a replica now that did not confirm the
    /// keys, or no longer belongs to this node.
    NotAsked,
}

/// What a claim step that failed waits for before it is taken again.
enum ClaimStepWait {
    /// Nothing: it is taken again at once, as the next run of a holder's owner is asked.
    Now,
    /// The domain's next installed revision, which changes the topology.
    Revision,
    /// The return of this owner of a holder, which left the membership, or the domain's next
    /// installed revision, which names the holder's next owner. The wait ends without either once
    /// the owner is lost, as [`Runtime::owner_is_lost`] says.
    Owner(ClusterNodeName),
    /// The next state assignment this node publishes, which publishes the identities of states, or
    /// the domain's next installed revision. As a node applies a schedule it does both, in this
    /// order, and publishes the previous assignments again when it can't apply it.
    Application,
    /// A change of what one of these holding units publishes about the transition, or the
    /// domain's next installed revision, which can move them and gives one that no node owns an
    /// owner. The wait ends without either once the owner of one of them is lost, or no node can take
    /// one that has none.
    Holders(BTreeSet<Unit>),
    /// The declared retry interval, or the domain's next installed revision: nothing announces that
    /// the owner of a branch table can be read again.
    Table,
    /// Nothing: the end of the step's unit's moves ended its fetch, which waited for a connection,
    /// so nobody waits for the step any more.
    Ended,
    /// Nothing ends the failure, so the step is not taken again.
    Never,
}

/// The wait on one holding unit a claim step joined, at the node that owned the unit then. A
/// planned move gives the unit another owner, which the step joins anew once that one refuses it.
struct JoinedHolder {
    owner: ClusterNodeName,
    wait: HolderWait,
}

/// A claim step's wait on what one holding unit publishes about its part of the transition: on
/// this node's registry when this node owns the unit, through the question to its owner otherwise.
enum HolderWait {
    Local(watch::Receiver<()>),
    Remote(RemoteUnitWait<PartitionHoldingsQuestion>),
}

impl HolderWait {
    /// Marks every change so far seen, before the step is taken again.
    fn arm(&mut self) {
        match self {
            Self::Local(changes) => changes.mark_unchanged(),
            Self::Remote(wait) => wait.arm(),
        }
    }

    /// Resolves once what the unit publishes changed since the wait was last armed.
    async fn changed(&mut self) {
        match self {
            Self::Local(changes) => {
                if changes.changed().await.is_err() {
                    // The registry is gone with its node, which ends the step's unit.
                    std::future::pending::<()>().await;
                }
            }
            Self::Remote(wait) => wait.changed().await,
        }
    }
}

/// Every way moving one key between units fails. Each leaves the key's state in its holder, so a
/// claimant whose failure something announces the end of takes the step again then.
#[derive(Debug, thiserror::Error)]
pub(super) enum PartitionClaimError {
    #[error("the partition topology of {entity:?} changed before the key lookup")]
    TopologyChanged { entity: NodeRef },
    #[error("locating a retained key of {entity:?} could not obtain bounded memory")]
    LookupAdmission { entity: NodeRef },
    #[error("unit {unit:?} of {entity:?} has no owner in the installed schedule")]
    UnitUnowned { entity: NodeRef, unit: Unit },
    #[error("the owner of unit {unit:?} of {entity:?} did not answer")]
    Request { entity: NodeRef, unit: Unit },
    #[error("the owner of unit {unit:?} of {entity:?} refused the request")]
    Refused {
        entity: NodeRef,
        unit: Unit,
        failure: RemoteOperationFailure,
    },
    #[error("the owner of unit {unit:?} of {entity:?} answered another request")]
    UnexpectedAnswer { entity: NodeRef, unit: Unit },
    #[error(
        "the catalog unit {unit:?} of {entity:?} answered names a key that is not a branch key"
    )]
    CatalogKey { entity: NodeRef, unit: Unit },
    #[error("a released checkpoint names a placement this node cannot read")]
    ReleasedPlacement,
    #[error("the released state of {branch} could not be fetched from its holder, unit {unit:?}")]
    Fetch { unit: Unit, branch: BranchScope },
    #[error("the released state of {branch} could not be installed under this unit")]
    Install { branch: BranchScope },
    #[error(
        "unit {unit:?} released {branch} with WASM guest state of a lifetime that this node has \
         yet to apply"
    )]
    UnappliedLifetime { unit: Unit, branch: BranchScope },
    #[error(
        "unit {unit:?} released {branch} with WASM guest state of a lifetime that this node knows \
         to be replaced"
    )]
    ReplacedLifetime { unit: Unit, branch: BranchScope },
    #[error("the branch of a released key could not be restored here ({branch})")]
    Restore { branch: BranchScope },
    #[error("the released row of {branch} is not a row of the relay's schema")]
    ReleasedRow { branch: BranchScope },
    #[error(
        "the branch table that tells whether unit {unit:?} of {entity:?} keeps a key it released \
         could not be read"
    )]
    HolderTable { entity: NodeRef, unit: Unit },
    #[error("a unit of {entity:?} lost its owner while no other node can take it over")]
    OwnerLost { entity: NodeRef },
    #[error("the unit's moves ended before the claim completed")]
    Ended,
}

impl PartitionClaimError {
    /// How a step of `entity` ends that failed with `error` and waited for an owner which is lost.
    fn owner_lost(entity: &NodeRef, error: Report<Self>) -> Report<Self> {
        error.change_context(Self::OwnerLost {
            entity: entity.clone(),
        })
    }

    /// Whether the step ended because the owner of a unit it needs is lost. That happens only while
    /// this node stops, together with every other node that could go on, and is no defect.
    pub(super) fn is_a_lost_owner(&self) -> bool {
        matches!(self, Self::OwnerLost { .. })
    }
}

/// The interconnect request that carries a step of a claim, and with it the streams the step can
/// keep from others while it waits for its answer.
///
/// A parametrizer's partition can ask for a placement, which holds a shared stream until the
/// partition answers it. A processor's unit can need room in the next relay before it answers. A
/// reingestor that reads the relay can need a shared stream before it makes that room, and the next
/// processor makes it only once a claim of its own was answered. Were two of these to take streams
/// from each other, one could wait for a stream that only its own answer frees. So each travels as
/// a request of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClaimRequestKind {
    /// To another partition of the parametrizer.
    Partition,
    /// To a unit that answers from what it holds: a materialized relay's, or a processor's that is
    /// asked which keys it holds.
    State,
    /// To a processor's unit that releases a key, or forgets a copy that a claim or input waits to
    /// be gone.
    Processor,
    /// To a processor's unit that forgets keys whose claims have ended, which holds up no input.
    ProcessorForget,
}

impl ClaimRequestKind {
    /// The request that asks a unit of `entity` which keys it holds.
    fn reading(entity: &NodeRef) -> Self {
        match entity.kind {
            ModelKind::Parametrizer => Self::Partition,
            _ => Self::State,
        }
    }

    /// The request that asks a unit of `entity` to release a key.
    fn releasing(entity: &NodeRef) -> Self {
        match entity.kind {
            ModelKind::Parametrizer => Self::Partition,
            ModelKind::Relay => Self::State,
            _ => Self::Processor,
        }
    }

    /// The request that asks a unit of `entity` to forget keys while `awaited_by` waits for it.
    fn forgetting(entity: &NodeRef, awaited_by: ForgetAwaitedBy) -> Self {
        match (Self::releasing(entity), awaited_by) {
            (Self::Processor, ForgetAwaitedBy::Transition) => Self::ProcessorForget,
            (kind, _) => kind,
        }
    }
}

/// What goes on once a holder has confirmed that it forgot a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ForgetAwaitedBy {
    /// A claim that has received the newest copy, and installs it once the claimant's own outdated
    /// one is gone.
    Claim,
    /// Input of the key, which the holder keeps waiting until its copy is gone. Its unit takes no
    /// other input once it keeps as much as it may, and a processor before it then waits too.
    HolderInput,
    /// Only the end of the transition: the claimant has the key already.
    Transition,
}

impl ForgetAwaitedBy {
    /// What goes on once a holder has forgotten a key that its claimant has taken over.
    /// `holder_waits` says whether input of the key may wait in the holder.
    pub(super) fn after_claim(holder_waits: bool) -> Self {
        if holder_waits {
            Self::HolderInput
        } else {
            Self::Transition
        }
    }
}

/// Sends `claim` to `owner` until it is answered. A request that fails on the way is sent again by
/// the transport, once a connection to the owner can carry it, until the owner answers or its run or
/// membership ends.
async fn until_owner_answers<M>(
    dispatcher: &RemoteDispatcher,
    owner: &ClusterNodeName,
    claim: M,
) -> error_stack::Result<PartitionTransitionResponse, RequestError>
where
    M: InterconnectRequest<Response = PartitionTransitionResponse> + Clone,
{
    dispatcher
        .retry::<M>(owner)
        .until_answered(|| dispatcher.request(owner, claim.clone()))
        .await
}

impl Runtime {
    /// The node owning `unit` of `entity` in the installed revision of `domain`.
    pub(super) fn partition_unit_owner(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        unit: Unit,
    ) -> error_stack::Result<ClusterNodeName, PartitionClaimError> {
        let unowned = || {
            Report::new(PartitionClaimError::UnitUnowned {
                entity: entity.clone(),
                unit,
            })
        };
        let execution = self.inner.executions.get(domain).ok_or_else(unowned)?;
        let node = execution.revision.nodes.get(entity).ok_or_else(unowned)?;
        let placement = node.units.get(&unit).ok_or_else(unowned)?;
        placement.primary_node.clone().ok_or_else(unowned)
    }

    /// Who owns those units of `entity` that `awaited` names, in the installed revision of `domain`.
    /// Before a claimant takes a key over, it asks the owner of every unit which copy of the key is
    /// the latest one.
    pub(super) fn partition_unit_owners(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        awaited: impl Fn(Unit) -> bool,
    ) -> AwaitedOwners {
        let Some(execution) = self.inner.executions.get(domain) else {
            return AwaitedOwners::default();
        };
        let Some(node) = execution.revision.nodes.get(entity) else {
            return AwaitedOwners::default();
        };
        node.units
            .iter()
            .filter(|(unit, _)| awaited(**unit))
            .map(|(_, placement)| placement.primary_node.clone())
            .collect()
    }

    /// The node that answers `request`: the owner of the unit it asks.
    ///
    /// A partition of a parametrizer is owned by whom this node's service of it names, as for every
    /// other question about the partition. A planned move installs the service before this node
    /// turns to any domain's execution, so the request goes to the partition's next owner while the
    /// execution still names the one that rests. A node that builds a domain has the services before
    /// it has an execution.
    fn asked_unit_owner(
        &self,
        request: &PartitionTransitionRequest,
    ) -> error_stack::Result<ClusterNodeName, PartitionClaimError> {
        let subject = request.subject();
        let unit = request.asked_unit();
        let Some(partition) = subject.partition(unit) else {
            return self.partition_unit_owner(&subject.domain, &subject.entity, unit);
        };
        self.branch_partition_owner(&partition)
            .change_context_lazy(|| PartitionClaimError::UnitUnowned {
                entity: subject.entity.clone(),
                unit,
            })
    }

    /// Sends `request` to the owner of the unit it asks, as the request `kind` names, answering it
    /// here when this node owns the unit.
    async fn send_partition_request(
        &self,
        request: PartitionTransitionRequest,
        kind: ClaimRequestKind,
    ) -> error_stack::Result<PartitionTransitionAnswer, PartitionClaimError> {
        let owner = self.asked_unit_owner(&request)?;
        let entity = request.subject().entity.clone();
        let unit = request.asked_unit();
        let unsent = || PartitionClaimError::Request {
            entity: entity.clone(),
            unit,
        };
        let answer = match self.inner.remote_dispatcher.load_full() {
            Some(dispatcher) if &owner != dispatcher.local_node_id() => {
                let answered = match kind {
                    ClaimRequestKind::Partition => {
                        until_owner_answers(&dispatcher, &owner, BranchClaimRequest(request)).await
                    }
                    ClaimRequestKind::State => {
                        until_owner_answers(&dispatcher, &owner, StateClaimRequest(request)).await
                    }
                    ClaimRequestKind::Processor => {
                        until_owner_answers(&dispatcher, &owner, ProcessorClaimRequest(request))
                            .await
                    }
                    ClaimRequestKind::ProcessorForget => {
                        until_owner_answers(&dispatcher, &owner, ProcessorForgetRequest(request))
                            .await
                    }
                };
                answered.change_context_lazy(unsent)?.result
            }
            Some(_) => self.answer_partition_transition(request).await,
            // A node in no cluster asks the units it runs itself. When a peer unit runs locally in
            // this process (e.g. single-node or in-process tests), transient NotReady/Unavailable
            // waits on local holdings publications; when no local task runs for that unit, nothing
            // will answer and the step ends at once.
            None => {
                let unit_runs_here = self
                    .inner
                    .executions
                    .get(&request.subject().domain)
                    .is_some_and(|execution| {
                        execution
                            .node_tasks
                            .contains_key(&nervix_models::NodeUnitRef::new(entity.clone(), unit))
                    });
                match self.answer_partition_transition(request).await {
                    Err(
                        RemoteOperationFailure::NotReady { .. }
                        | RemoteOperationFailure::Unavailable { .. },
                    ) if !unit_runs_here => return Err(Report::new(unsent())),
                    answer => answer,
                }
            }
        };
        answer.map_err(|failure| {
            Report::new(PartitionClaimError::Refused {
                entity: entity.clone(),
                unit,
                failure,
            })
        })
    }

    /// Asks the holder `subject` names to release to the claimant, whose unit executes in
    /// `transition`, what it keeps of `key`, at `time`.
    ///
    /// Once the holder gave that up, a statement finds the key's branch in the claimant's unit
    /// alone, and only if a table on this node tells of it. So before the holder is asked, a table
    /// here tells of the branch, or whoever goes by the tables waits for their owners.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a unit asks for what a holder keeps of a key once, again only after a \
                      failed attempt"
        )
    )]
    pub(super) async fn ask_for_state(
        &self,
        subject: &PartitionClaimSubject,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
        time: PartitionReleaseTime,
    ) -> error_stack::Result<PartitionClaimOutcome, PartitionClaimError> {
        self.expect_taken_branch(&subject.domain, transition, key);
        self.request_partition_release(subject, key, time).await
    }

    /// Asks the holder `subject` names to release `key` at `time`. A unit that takes over what the
    /// holder keeps of the key asks with [`Self::ask_for_state`].
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a claimant asks for the release of a key once, again only after a failed \
                      attempt"
        )
    )]
    pub(super) async fn request_partition_release(
        &self,
        subject: &PartitionClaimSubject,
        key: &BranchKey,
        time: PartitionReleaseTime,
    ) -> error_stack::Result<PartitionClaimOutcome, PartitionClaimError> {
        let request = PartitionTransitionRequest::Release {
            subject: subject.clone(),
            key: BranchKey::to_remote_key(&Some(key.clone())),
            time,
        };
        let kind = ClaimRequestKind::releasing(&subject.entity);
        match self.send_partition_request(request, kind).await? {
            PartitionTransitionAnswer::Claim(outcome) => Ok(outcome),
            PartitionTransitionAnswer::Located(_)
            | PartitionTransitionAnswer::Forgotten
            | PartitionTransitionAnswer::CatalogShard(_)
            | PartitionTransitionAnswer::ClaimStatus(_)
            | PartitionTransitionAnswer::Takeover(_) => {
                Err(Report::new(PartitionClaimError::UnexpectedAnswer {
                    entity: subject.entity.clone(),
                    unit: subject.holder,
                }))
            }
        }
    }

    /// Asks the claimant unit `subject.claimant` whether it has taken over `fingerprint`.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a moved holding unit asks a claimant once per resting misplaced key"
        )
    )]
    pub(super) async fn request_partition_claim_status(
        &self,
        subject: &PartitionClaimSubject,
        fingerprint: BranchKeyFingerprint,
    ) -> error_stack::Result<PartitionKeyTakeover, PartitionClaimError> {
        let request = PartitionTransitionRequest::ClaimStatus {
            subject: subject.clone(),
            fingerprint,
        };
        let kind = ClaimRequestKind::reading(&subject.entity);
        match self.send_partition_request(request, kind).await? {
            PartitionTransitionAnswer::ClaimStatus(status) => Ok(status),
            PartitionTransitionAnswer::Located(_)
            | PartitionTransitionAnswer::Claim(_)
            | PartitionTransitionAnswer::Forgotten
            | PartitionTransitionAnswer::CatalogShard(_)
            | PartitionTransitionAnswer::Takeover(_) => {
                Err(Report::new(PartitionClaimError::UnexpectedAnswer {
                    entity: subject.entity.clone(),
                    unit: subject.claimant,
                }))
            }
        }
    }

    /// Whether the `copy` of `key`'s state that the holder `subject` names released to the claimant,
    /// whose unit executes in `transition`, stays with that holder after all.
    pub(super) async fn released_copy_stays(
        &self,
        subject: &PartitionClaimSubject,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
        copy: HeldCopy,
    ) -> error_stack::Result<bool, PartitionClaimError> {
        let PartitionClaimSubject {
            domain,
            entity,
            holder,
            ..
        } = subject;
        let (unit, unread) = match self
            .copy_stays_with(domain, transition, *holder, key, copy)
            .await
        {
            Ok(stays) => return Ok(stays),
            Err(failed) => failed,
        };
        let entity = entity.clone();
        let failure = if self.table_is_lost(domain, transition, unit) {
            // Nobody can say any more which partition goes on with the copy's branch, so the copy
            // stays where it is.
            PartitionClaimError::OwnerLost { entity }
        } else {
            PartitionClaimError::HolderTable { entity, unit }
        };
        Err(unread.change_context(failure))
    }

    /// Waits until no capture of this node holds `domain`, after which a key's former holder may be
    /// told to forget it. Nothing is returned when `ended` comes during the wait: then nobody may be
    /// told. Without a hold there is nothing to wait for, whatever ended.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a claimant waits for the end of a capture once before a key's former holder \
                      forgets it"
        )
    )]
    pub(super) async fn until_holders_may_forget(
        &self,
        domain: &DomainName,
        ended: &CancellationToken,
    ) -> Option<()> {
        // No capture holds a domain this node no longer has.
        if let Ok(clock) = self.domain_clock_lifecycle(domain)
            && clock.is_held_for_capture()
        {
            nervix_primitives::select! {
                // Where both ended, the claimant's end decides.
                biased;
                () = ended.cancelled() => return None,
                () = clock.capture_hold_ended() => {}
            }
        }
        Some(())
    }

    /// Asks the holder `subject` names to forget the keys of `page`. Input waiting for its former
    /// copy continues after the holder's local save; transition settlement waits for replicas.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a claimant asks a holder to forget a key once, again only after a failed \
                      attempt"
        )
    )]
    pub(super) async fn request_partition_forget(
        &self,
        subject: &PartitionClaimSubject,
        page: &ForgetPage,
        awaited_by: ForgetAwaitedBy,
    ) -> error_stack::Result<(), PartitionClaimError> {
        let request = PartitionTransitionRequest::Forget {
            subject: subject.clone(),
            keys: page.keys.clone(),
            confirmation: match awaited_by {
                ForgetAwaitedBy::HolderInput => PartitionForgetConfirmation::Stored,
                ForgetAwaitedBy::Claim | ForgetAwaitedBy::Transition => {
                    PartitionForgetConfirmation::Replicated
                }
            },
        };
        let kind = ClaimRequestKind::forgetting(&subject.entity, awaited_by);
        match self.send_partition_request(request, kind).await? {
            PartitionTransitionAnswer::Forgotten => Ok(()),
            PartitionTransitionAnswer::Located(_)
            | PartitionTransitionAnswer::Claim(_)
            | PartitionTransitionAnswer::CatalogShard(_)
            | PartitionTransitionAnswer::ClaimStatus(_)
            | PartitionTransitionAnswer::Takeover(_) => {
                Err(Report::new(PartitionClaimError::UnexpectedAnswer {
                    entity: subject.entity.clone(),
                    unit: page.holder,
                }))
            }
        }
    }

    /// Asks the claimant `subject` names whether it has `key`, which this node's unit released to
    /// it, so that the unit may give up the copy it kept.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a holder asks about a key it gave away only for a record that needs the key \
                      there"
        )
    )]
    pub(super) async fn request_key_takeover(
        &self,
        subject: &PartitionClaimSubject,
        key: &BranchKey,
    ) -> error_stack::Result<KeyTakeover, PartitionClaimError> {
        let request = PartitionTransitionRequest::Takeover {
            subject: subject.clone(),
            key: BranchKey::to_remote_key(&Some(key.clone())),
        };
        let kind = ClaimRequestKind::reading(&subject.entity);
        match self.send_partition_request(request, kind).await? {
            PartitionTransitionAnswer::Takeover(takeover) => Ok(takeover),
            PartitionTransitionAnswer::Located(_)
            | PartitionTransitionAnswer::Claim(_)
            | PartitionTransitionAnswer::Forgotten
            | PartitionTransitionAnswer::CatalogShard(_)
            | PartitionTransitionAnswer::ClaimStatus(_) => {
                Err(Report::new(PartitionClaimError::UnexpectedAnswer {
                    entity: subject.entity.clone(),
                    unit: subject.claimant,
                }))
            }
        }
    }

    /// Has the unit `subject` names as holder forget the keys of `page`, once the claimant's node
    /// has stored them and the replicas of its unit have confirmed them as `taken` says: the last
    /// step of each key's claim. `awaited_by` says what goes on then. The step is taken like every
    /// claim step, so [`Self::until_partition_step`] says when a failed one is taken again.
    ///
    /// Until then the holder's copy can be the only one on another server, so losing the
    /// claimant's server would lose the key's state. A replica that joins the claimant's unit in
    /// the meantime has to confirm the keys as well. `ended` ends with the claimant's moves. When it
    /// comes during the wait, the holder is not asked and nothing is returned: it may hold the only
    /// other copy, and whoever claims for the unit next finds out. A step that has nothing to wait
    /// for goes ahead even then, since a unit settles its claims as it ends.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a claimant has a key's former holder forget it once per claim, again only \
                      once its unit got another replica"
        )
    )]
    pub(super) async fn forget_claimed_keys(
        &self,
        subject: &PartitionClaimSubject,
        page: &ForgetPage,
        taken: &TakenOver,
        awaited_by: ForgetAwaitedBy,
        ended: &CancellationToken,
    ) -> Option<error_stack::Result<(), PartitionClaimError>> {
        if awaited_by == ForgetAwaitedBy::HolderInput {
            // An older record of a grown topic waits in the holder until the holder drops this
            // copy, and holds up everything behind it on that external partition. The claimant's
            // own node has stored the key by now. This input waits only for the holder's local
            // save; the holder keeps the removal published until its own replicas store it.
            return self
                .forget_held_keys(subject, page, &HeldBy::Nobody, awaited_by, ended)
                .await
                .map(|result| result.map(|_| ()));
        }
        loop {
            nervix_primitives::task::consume_budget().await;
            let held = self
                .until_replicas_hold(taken, WhileMissing::Wait, ended)
                .await?;
            match self
                .forget_held_keys(subject, page, &held, awaited_by, ended)
                .await?
            {
                Ok(ForgetOutcome::Forgotten) => return Some(Ok(())),
                Ok(ForgetOutcome::NotAsked) => {}
                Err(error) => return Some(Err(error)),
            }
        }
    }

    /// Has the unit `subject` names as holder confirm a removal on its replicas after an earlier
    /// `Stored` forget already dropped the holder's local copy.
    ///
    /// Waits for the claimant's replicas like [`Self::forget_claimed_keys`], and also sends the
    /// follow-up forget with [`HeldBy::Nobody`] once the moved branch is missing from this unit's
    /// catalog and every partition view in `transition` confirms that the branch ended everywhere.
    /// A temporary absence during a state replacement such as a WASM reset still sees the branch
    /// named in its partition view and keeps waiting for the replacement state.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a claimant confirms a locally-forgotten key on its holder's replicas once \
                      per claim, again only once its unit got another replica"
        )
    )]
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn forget_claimed_keys_after_local_forget(
        &self,
        subject: &PartitionClaimSubject,
        page: &ForgetPage,
        taken: &TakenOver,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
        incarnation: Option<u64>,
        ended: &CancellationToken,
    ) -> Option<error_stack::Result<(), PartitionClaimError>> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let held = self
                .until_replicas_hold_or_branch_ended(
                    taken,
                    &subject.domain,
                    transition,
                    key,
                    incarnation,
                    ended,
                )
                .await?;
            match self
                .forget_held_keys(subject, page, &held, ForgetAwaitedBy::Transition, ended)
                .await?
            {
                Ok(ForgetOutcome::Forgotten) => return Some(Ok(())),
                Ok(ForgetOutcome::NotAsked) => {}
                Err(error) => return Some(Err(error)),
            }
        }
    }

    /// Has the unit `subject` names as holder forget the keys of `page`, which this node has stored
    /// and `held` confirmed, unless the claimant's unit has another replica by the time the holder
    /// is asked. It is taken like every claim step, so [`Self::until_partition_step`] says when a
    /// failed one is taken again.
    ///
    /// Nothing is returned, and no holder asked, when `ended` comes during the wait
    /// [`Self::until_holders_may_forget`] describes.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a claimant asks a holder to forget a key once its replicas have it, again \
                      only once what ended a failed attempt arrived"
        )
    )]
    pub(super) async fn forget_held_keys(
        &self,
        subject: &PartitionClaimSubject,
        page: &ForgetPage,
        held: &HeldBy,
        awaited_by: ForgetAwaitedBy,
        ended: &CancellationToken,
    ) -> Option<error_stack::Result<ForgetOutcome, PartitionClaimError>> {
        self.until_holders_may_forget(&subject.domain, ended)
            .await?;
        // A copy can settle every claim since the last snapshot at once, and all their forgets then
        // wait here. The step is many times the size of the wait, so it is built after it.
        let step = Box::pin(self.until_partition_step(
            &subject.domain,
            &subject.entity,
            ended,
            || async {
                if !self.is_still_held(held) {
                    return Ok(ForgetOutcome::NotAsked);
                }
                self.request_partition_forget(subject, page, awaited_by)
                    .await?;
                Ok(ForgetOutcome::Forgotten)
            },
        ));
        step.await
    }
}

impl Runtime {
    /// Takes one claim step with `attempt` until it succeeds or fails on a cause nothing announces
    /// the end of. Absent once `ended`, the end of the step's unit's moves, ends its wait, or the
    /// wait of the attempt's fetch for a connection.
    ///
    /// Before each attempt the step subscribes to every announcement that ends a cause it may fail
    /// on, so one that comes while the attempt runs takes the step again. A topology that changed
    /// or a unit with no owner waits for the domain's next installed revision; a state identity
    /// not published yet, or WASM guest state of a lifetime that only the holder's node applied, for
    /// this node to go on applying the schedule; a holder that cannot answer yet, one that released
    /// WASM guest state replaced since, or holders that hold indistinguishable copies, for what those
    /// holders publish to change. A request or fetch that fails on the way was sent again by the
    /// transport already, so one that reaches here ended with its owner's run, taken again at once,
    /// or with its membership. Membership can drop an owner for a moment and list it again while it
    /// stays the owner, so such a step waits for the owner's return or for a revision that names the
    /// unit's next owner. Neither comes once every node stops: a step that waits for such an owner,
    /// for what one of its units publishes or for a unit with no owner then ends with
    /// [`PartitionClaimError::OwnerLost`]. Every other failure returns at once.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a claim step waits for what can end its failure and is taken again once it \
                      arrives"
        )
    )]
    pub(super) async fn until_partition_step<T, F, Fut>(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        ended: &CancellationToken,
        mut attempt: F,
    ) -> Option<error_stack::Result<T, PartitionClaimError>>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = error_stack::Result<T, PartitionClaimError>>,
    {
        // Joined once a holder first refused the step, and kept while the step waits, so a later
        // refusal waits for the holder's next change rather than its current state.
        let mut holders = BTreeMap::<Unit, JoinedHolder>::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut revisions = self.installed_revisions(domain);
            let mut assignments = self.state_assignment_publications();
            for holder in holders.values_mut() {
                holder.wait.arm();
            }
            let error = match attempt().await {
                Ok(_) if ended.is_cancelled() => return None,
                Ok(done) => return Some(Ok(done)),
                Err(error) => error,
            };
            let wait = self.claim_step_wait(domain, entity, &error);
            if let ClaimStepWait::Never = wait {
                return Some(Err(error));
            }
            if let ClaimStepWait::Ended = wait {
                return None;
            }
            debug!(
                domain = domain.as_str(),
                entity = %entity.identifier,
                error = %format_args!("{error:#}"),
                "a partition claim step waits for what can end its failure"
            );
            let waited = match wait {
                ClaimStepWait::Never | ClaimStepWait::Ended | ClaimStepWait::Now => continue,
                // The end of the unit's moves wins over what arrives with it.
                ClaimStepWait::Revision => {
                    nervix_primitives::select! {
                        biased;
                        () = ended.cancelled() => false,
                        () = revision_changed(&mut revisions) => true,
                    }
                }
                ClaimStepWait::Owner(owner) => {
                    let dispatcher = self.inner.remote_dispatcher.load_full();
                    let returned = async {
                        match &dispatcher {
                            Some(dispatcher) => dispatcher.target_returned(&owner).await,
                            None => std::future::pending::<()>().await,
                        }
                    };
                    let asked = || AwaitedOwners::from_iter([Some(owner.clone())]);
                    nervix_primitives::select! {
                        biased;
                        () = ended.cancelled() => false,
                        () = revision_changed(&mut revisions) => true,
                        () = returned => true,
                        () = self.until_owner_is_lost(asked) => {
                            return Some(Err(PartitionClaimError::owner_lost(entity, error)));
                        }
                    }
                }
                ClaimStepWait::Application => {
                    nervix_primitives::select! {
                        biased;
                        () = ended.cancelled() => false,
                        () = revision_changed(&mut revisions) => true,
                        changed = assignments.changed() => {
                            changed.verified("the runtime that announces lives while it runs a unit");
                            true
                        }
                    }
                }
                ClaimStepWait::Holders(units) => {
                    // A holder first joined now is read again at once: what it published before
                    // the join may already have ended the failure.
                    if self.join_holders(domain, entity, &units, &mut holders) {
                        continue;
                    }
                    let mut changes = holders
                        .iter_mut()
                        .filter(|(unit, _)| units.contains(*unit))
                        .map(|(_, holder)| Box::pin(holder.wait.changed()))
                        .collect::<Vec<_>>();
                    let any_holder = async {
                        if changes.is_empty() {
                            std::future::pending::<()>().await;
                        }
                        futures_util::future::select_all(changes.iter_mut()).await;
                    };
                    let owners =
                        || self.partition_unit_owners(domain, entity, |unit| units.contains(&unit));
                    nervix_primitives::select! {
                        biased;
                        () = ended.cancelled() => false,
                        () = revision_changed(&mut revisions) => true,
                        () = any_holder => true,
                        () = self.until_owner_is_lost(owners) => {
                            return Some(Err(PartitionClaimError::owner_lost(entity, error)));
                        }
                    }
                }
                ClaimStepWait::Table => {
                    nervix_primitives::select! {
                        biased;
                        () = ended.cancelled() => false,
                        () = revision_changed(&mut revisions) => true,
                        () = self.until_table_is_read_again() => true,
                    }
                }
            };
            if !waited {
                return None;
            }
        }
    }

    /// Waits before a branch table is read again whose owner did not answer.
    pub(super) async fn until_table_is_read_again(&self) {
        nervix_primitives::declare_timer!(
            retry,
            "Read a partition's branch table again after its owner or the transport failed",
            setting = "ownership-handoff-poll-interval" => nervix_primitives::time::sleep(
                self.branch_follow_retry_interval()
            )
        )
        .await;
    }

    /// What a claim step that failed with `error` waits for before it is taken again.
    fn claim_step_wait(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        error: &Report<PartitionClaimError>,
    ) -> ClaimStepWait {
        match error.current_context() {
            PartitionClaimError::Ended => ClaimStepWait::Ended,
            PartitionClaimError::TopologyChanged { .. } => ClaimStepWait::Revision,
            PartitionClaimError::UnitUnowned { unit, .. } => {
                ClaimStepWait::Holders(BTreeSet::from([*unit]))
            }
            PartitionClaimError::Install { .. } if error.contains::<StateIdentityError>() => {
                ClaimStepWait::Application
            }
            PartitionClaimError::UnappliedLifetime { .. } => ClaimStepWait::Application,
            // The released state was replaced, by a WASM state reset for example. Its holder answers
            // the release again, with what it holds now.
            PartitionClaimError::ReplacedLifetime { unit, .. } => {
                ClaimStepWait::Holders(BTreeSet::from([*unit]))
            }
            PartitionClaimError::Fetch { unit, .. } if released_state_is_gone(error) => {
                ClaimStepWait::Holders(BTreeSet::from([*unit]))
            }
            PartitionClaimError::Request { unit, .. } | PartitionClaimError::Fetch { unit, .. } => {
                match RetryEnd::of(error) {
                    Some(RetryEnd::RunEnded) => ClaimStepWait::Now,
                    Some(RetryEnd::MemberLeft) => {
                        match self.partition_unit_owner(domain, entity, *unit) {
                            Ok(owner) => ClaimStepWait::Owner(owner),
                            // No node owns the unit any more.
                            Err(_) => ClaimStepWait::Holders(BTreeSet::from([*unit])),
                        }
                    }
                    Some(RetryEnd::CallerStopped) => ClaimStepWait::Ended,
                    // A request with no end of its retries was never sent: this node has no
                    // interconnect, and nothing announces one, since a node attaches its
                    // interconnect as it joins, before any graph runs.
                    Some(
                        RetryEnd::TransportStopped
                        | RetryEnd::DeadlinePassed
                        | RetryEnd::Unavoidable,
                    )
                    | None => ClaimStepWait::Never,
                }
            }
            PartitionClaimError::Refused { unit, failure, .. } => match failure {
                RemoteOperationFailure::NotReady { .. }
                | RemoteOperationFailure::Unavailable { .. }
                | RemoteOperationFailure::Rejected { .. } => {
                    ClaimStepWait::Holders(BTreeSet::from([*unit]))
                }
                RemoteOperationFailure::Failed { .. } => ClaimStepWait::Never,
            },
            PartitionClaimError::HolderTable { .. } => ClaimStepWait::Table,
            PartitionClaimError::OwnerLost { .. }
            | PartitionClaimError::LookupAdmission { .. }
            | PartitionClaimError::UnexpectedAnswer { .. }
            | PartitionClaimError::CatalogKey { .. }
            | PartitionClaimError::ReleasedPlacement
            | PartitionClaimError::Install { .. }
            | PartitionClaimError::Restore { .. }
            | PartitionClaimError::ReleasedRow { .. } => ClaimStepWait::Never,
        }
    }

    /// Joins the wait on what each of `units` publishes at its owner, unless the step waits on it
    /// there already. Whether any was joined now.
    fn join_holders(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        units: &BTreeSet<Unit>,
        holders: &mut BTreeMap<Unit, JoinedHolder>,
    ) -> bool {
        let mut joined = false;
        for unit in units {
            // A unit with no owner now waits for the revision that places it.
            let Ok(owner) = self.partition_unit_owner(domain, entity, *unit) else {
                continue;
            };
            if holders
                .get(unit)
                .is_some_and(|holder| holder.owner == owner)
            {
                continue;
            }
            let holding = DomainNodeUnitRef::new(entity.clone().in_domain(domain), *unit);
            let wait =
                if self.inner.remote_dispatcher.load().is_none() || self.is_local_node(&owner) {
                    HolderWait::Local(self.inner.partition_holdings.subscribe())
                } else {
                    let Some(wait) = self.await_remote_unit::<PartitionHoldingsQuestion>(
                        &owner,
                        holding.clone(),
                        holding,
                    ) else {
                        continue;
                    };
                    HolderWait::Remote(wait)
                };
            holders.insert(*unit, JoinedHolder { owner, wait });
            joined = true;
        }
        joined
    }
}

/// Whether a released checkpoint could not be fetched because its holder's assignment, revision,
/// or history changed before the transfer opened.
fn released_state_is_gone(error: &Report<PartitionClaimError>) -> bool {
    if let Some(request) = error.downcast_ref::<RequestError>() {
        return request.is_stream_precondition_change();
    }
    matches!(
        error.downcast_ref::<RemoteOperationFailure>(),
        Some(RemoteOperationFailure::Unavailable { .. })
    ) || matches!(
        error.downcast_ref::<super::state_checkpoint_transfer::CheckpointTransferError>(),
        Some(super::state_checkpoint_transfer::CheckpointTransferError::PreconditionChanged { .. })
    )
}

/// Resolves once the domain installs a revision after the subscription was taken or last seen;
/// never while this node holds no lifecycle of the domain.
pub(super) async fn revision_changed(revisions: &mut Option<watch::Receiver<u64>>) {
    match revisions {
        Some(revisions) => {
            if revisions.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
        None => std::future::pending::<()>().await,
    }
}
