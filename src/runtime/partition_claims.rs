//! The claims through which a unit of a branch-keyed entity takes over the keys a previous
//! partition count placed in another unit of the same entity.
//!
//! Layer: data plane.
//!
//! - **Owns.** A claimant unit's catalog of the keys other units hold for it, the input it parks
//!   for a key while that key is unresolved or claimed, the bound on that parked input, which
//!   claims are in flight and what a failed step waits for before it is taken again; the requests
//!   a claimant sends to the owner of a holding unit (a release, a forget, a catalog page), which
//!   interconnect request carries each, which keys one forget names, and how each request fails;
//!   and naming where a claimed key's state came from.
//! - **Depends on.** Branch keys, execution-unit identity, the partition epoch an execution plan
//!   carries, the installed revision's unit owners, the owners the installed partition services
//!   name, which of these owners are lost, where a released copy belongs by the partitions' branch
//!   tables, and the interconnect claim exchange.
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
                  arrived"
    )
)]

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use error_stack::{Report, ResultExt as _};
use indexmap::IndexMap;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::Executor;
use nervix_interconnect::{
    BranchClaimRequest, InterconnectRequest, PartitionCatalogKey, PartitionClaimOutcome,
    PartitionClaimSubject, PartitionReleaseTime, PartitionTransitionAnswer,
    PartitionTransitionRequest, PartitionTransitionResponse, ProcessorClaimRequest,
    ProcessorForgetRequest, RemoteOperationFailure, RequestError, RetryEnd, StateClaimRequest,
};
use nervix_models::{
    BranchKeyFingerprint, ClusterNodeName, DomainName, DomainNodeUnitRef, ModelKind, NodeRef,
    ParametrizerName, PartitionEpochNumber, Unit,
};
use nervix_primitives::sync::{CancellationToken, watch};
use tracing::debug;

use super::{
    BranchKey, BranchScope, RelayPartitioning, RemoteDispatcher, Runtime, StateIdentityError,
    branch_key::BranchKeyPageBudget, lost_owners::AwaitedOwners,
    parametrizer_partition::copy_home::HeldCopy, partition_holdings::PartitionHoldingsQuestion,
    remote_unit_watch::RemoteUnitWait,
};
use crate::registry::ExecutionNode;

#[cfg(test)]
#[path = "partition_claims_replaced_state_tests.rs"]
mod replaced_state_tests;
#[cfg(all(test, feature = "shuttle"))]
#[path = "partition_claims_shuttle_tests.rs"]
mod shuttle_tests;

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
        Some(Self {
            parametrizer: transition.parametrizer.clone(),
            epoch: transition.epoch,
            current: RelayPartitioning::of(node.resolved_parametrization.as_ref()),
            previous: RelayPartitioning::of_partitions(transition.previous),
            holding: transition.holding.iter().copied().collect(),
            unit,
        })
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

    /// Whether the current count schedules this unit, rather than keeping it only because the
    /// previous count or an earlier one placed keys in it.
    pub(super) fn is_current_unit(&self) -> bool {
        self.current.units().contains(&self.unit)
    }

    /// Whether the previous count or an earlier retained layout placed keys in this unit, so other
    /// units may claim some of them and ask it to forget them.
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
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum KeyPartitionTarget {
    Known(Unit),
    Unknown,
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
        BTreeMap<BranchKeyFingerprint, Unit>,
    ),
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

/// What one claimant's catalog read found: every key another unit holds for it, by fingerprint.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct ReadCatalog {
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    keys: BTreeMap<BranchKeyFingerprint, CatalogedKey>,
}

impl ReadCatalog {
    pub(super) fn insert(&mut self, fingerprint: BranchKeyFingerprint, key: CatalogedKey) {
        self.keys.insert(fingerprint, key);
    }

    /// The unit holding each key, by fingerprint.
    pub(super) fn holders(&self) -> BTreeMap<BranchKeyFingerprint, Unit> {
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let mut holders = BTreeMap::new();
        for (fingerprint, cataloged) in &self.keys {
            holders.insert(*fingerprint, cataloged.holder);
        }
        holders
    }

    /// Whether it names no key.
    pub(super) fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    /// Every key the catalog names, in fingerprint order.
    pub(super) fn into_keys(self) -> Vec<CatalogedKey> {
        self.keys.into_values().collect()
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

/// The input one claimant unit parks for the keys it is resolving or claiming, bounded by a count
/// of parked inputs: once the bound is reached the unit stops taking input, so its relays hold the
/// rest back, until a resolution releases what it parked.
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
    /// waits, and returns how many there were.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the owner's predicate reads only its own branch registry, \
                                   which it holds exclusively")
    )]
    pub(super) fn settle_unawaited(&mut self, installed: impl Fn(&BranchKey) -> bool) -> usize {
        let Self {
            catalog,
            parked,
            claiming,
            ..
        } = self;
        let mut settled: usize = 0;
        claiming.retain(|key, _| {
            if parked.contains_key(key) || !installed(key) {
                return true;
            }
            if let ClaimCatalog::Read(holders) = catalog {
                holders.remove(&key.fingerprint());
            }
            settled = settled
                .checked_add(1)
                .assured("a unit claims fewer keys at once than it can address");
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
                let holder = *holders.get(&key.fingerprint())?;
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
        holders: BTreeMap<BranchKeyFingerprint, Unit>,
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
                Some(holder) => {
                    self.claiming.insert(key.clone(), *holder);
                    resolutions.push(CatalogResolution::Claim {
                        key,
                        holder: *holder,
                    });
                }
                None => {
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
            ClaimCatalog::Read(holders) => holders.contains_key(&key.fingerprint()),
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
        holders.get(&key.fingerprint()).copied()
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

    /// Parks a further input of `key`, whose claim installed its state, behind those that wait.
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
    #[error("units of {entity:?} hold indistinguishable copies of key {fingerprint}")]
    AmbiguousHolders {
        entity: NodeRef,
        fingerprint: BranchKeyFingerprint,
    },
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
/// partition answers it. A processor's unit can need a shared stream to report activity before it
/// answers, and room in the next relay, which the next processor makes only once a claim of its own
/// was answered. Were two of these to take streams from each other, one could wait for a stream
/// that only its own answer frees. So each travels as a request of its own.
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
    /// A claim, which takes the key from its latest holder once the outdated copies are gone.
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

    /// The node whose unit answers a claim about `subject`: the owner of the unit that may hold the
    /// key.
    ///
    /// A partition of a parametrizer is owned by whom this node's service of it names, as for every
    /// other question about the partition. A planned move installs the service before this node
    /// turns to any domain's execution, so the claim goes to the partition's next owner while the
    /// execution still names the one that rests. A node that builds a domain has the services before
    /// it has an execution.
    fn claim_holder_owner(
        &self,
        subject: &PartitionClaimSubject,
    ) -> error_stack::Result<ClusterNodeName, PartitionClaimError> {
        let Some(held) = subject.held_partition() else {
            return self.partition_unit_owner(&subject.domain, &subject.entity, subject.holder);
        };
        self.branch_partition_owner(&held).change_context_lazy(|| {
            PartitionClaimError::UnitUnowned {
                entity: subject.entity.clone(),
                unit: subject.holder,
            }
        })
    }

    /// Sends `request` to the owner of the holding unit its subject names as the request `kind`
    /// names, answering it here when this node owns the unit.
    async fn send_partition_request(
        &self,
        request: PartitionTransitionRequest,
        kind: ClaimRequestKind,
    ) -> error_stack::Result<PartitionTransitionAnswer, PartitionClaimError> {
        let owner = self.claim_holder_owner(request.subject())?;
        let PartitionClaimSubject {
            entity,
            holder: unit,
            ..
        } = request.subject().clone();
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
            // A node in no cluster asks the units it runs itself. Nobody answers for any other, and
            // nothing announces that somebody could.
            None => match self.answer_partition_transition(request).await {
                Err(
                    RemoteOperationFailure::NotReady { .. }
                    | RemoteOperationFailure::Unavailable { .. },
                ) => return Err(Report::new(unsent())),
                answer => answer,
            },
        };
        answer.map_err(|failure| {
            Report::new(PartitionClaimError::Refused {
                entity: entity.clone(),
                unit,
                failure,
            })
        })
    }

    /// Asks the holder `subject` names to release `key` at `time`.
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
            | PartitionTransitionAnswer::CatalogShard(_) => {
                Err(Report::new(PartitionClaimError::UnexpectedAnswer {
                    entity: subject.entity.clone(),
                    unit: subject.holder,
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
        let unread = match self
            .copy_stays_with(domain, transition, *holder, key, copy)
            .await
        {
            Ok(stays) => return Ok(stays),
            Err(error) => error,
        };
        let entity = entity.clone();
        let failure = if self.table_is_lost(domain, transition, *holder) {
            // Nobody can say any more which partition goes on with the copy's branch, so the copy
            // stays where it is.
            PartitionClaimError::OwnerLost { entity }
        } else {
            PartitionClaimError::HolderTable {
                entity,
                unit: *holder,
            }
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

    /// Asks the holder `subject` names to forget the keys of `page`, and returns once the holder's
    /// node has stored that the unit gave all of them away. `awaited_by` says what goes on then.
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
        };
        let kind = ClaimRequestKind::forgetting(&subject.entity, awaited_by);
        match self.send_partition_request(request, kind).await? {
            PartitionTransitionAnswer::Forgotten => Ok(()),
            PartitionTransitionAnswer::Located(_)
            | PartitionTransitionAnswer::Claim(_)
            | PartitionTransitionAnswer::CatalogShard(_) => {
                Err(Report::new(PartitionClaimError::UnexpectedAnswer {
                    entity: subject.entity.clone(),
                    unit: page.holder,
                }))
            }
        }
    }

    /// Has the unit `subject` names as holder forget the keys of `page`, once the claimant's node
    /// has stored them: the last step of each key's claim. `awaited_by` says what goes on then. The
    /// step is taken like every claim step, so [`Self::until_partition_step`] says when a failed one
    /// is taken again.
    ///
    /// While this node's capture holds the domain, the holder keeps the keys for its own capture, so
    /// this step first waits for the end of the hold. `ended` ends with the claimant's moves. When
    /// that comes during the wait, the holder is never asked and nothing is returned: it may hold
    /// the only state of a key by the time the domain runs again, and whoever claims for the unit
    /// next finds out. A step that has nothing to wait for goes ahead even then, since a unit settles
    /// its claims as it ends. A hold that begins later holds back no step under way, whose keys this
    /// node stored before its capture.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a claimant has a key's former holder forget it once per claim, again only \
                      once what ended a failed attempt arrived"
        )
    )]
    pub(super) async fn forget_claimed_keys(
        &self,
        subject: &PartitionClaimSubject,
        page: &ForgetPage,
        awaited_by: ForgetAwaitedBy,
        ended: &CancellationToken,
    ) -> Option<error_stack::Result<(), PartitionClaimError>> {
        self.until_holders_may_forget(&subject.domain, ended)
            .await?;
        // A copy can settle every claim since the last snapshot at once, and all their forgets then
        // wait here. The step is many times the size of the wait, so it is built after it.
        let step = Box::pin(self.until_partition_step(
            &subject.domain,
            &subject.entity,
            ended,
            || self.request_partition_forget(subject, page, awaited_by),
        ));
        step.await
    }

    /// A demanded inherited key may have moved to any external shard on growth. Ask holders
    /// about this fingerprint only, retaining no cross-product of partition and key catalogs.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a demanded key is located once per key and epoch, again only after a failed \
                      attempt"
        )
    )]
    pub(super) async fn locate_partition_key(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
    ) -> error_stack::Result<Option<Unit>, PartitionClaimError> {
        #[derive(Clone, Copy)]
        struct Candidate {
            unit: Unit,
            epoch: Option<PartitionEpochNumber>,
            current: bool,
        }
        let peers = {
            let installed = self.inner.executions.get(domain).ok_or_else(|| {
                Report::new(PartitionClaimError::TopologyChanged {
                    entity: entity.clone(),
                })
            })?;
            if installed
                .revision
                .partition_epochs
                .get(&transition.parametrizer)
                .is_none_or(|epoch| epoch.number != transition.epoch)
            {
                return Err(Report::new(PartitionClaimError::TopologyChanged {
                    entity: entity.clone(),
                }));
            }
            let node = installed.revision.nodes.get(entity).ok_or_else(|| {
                Report::new(PartitionClaimError::TopologyChanged {
                    entity: entity.clone(),
                })
            })?;
            node.units.keys().copied().collect::<Vec<_>>()
        };
        let admission = || PartitionClaimError::LookupAdmission {
            entity: entity.clone(),
        };
        let bytes = peers
            .len()
            .checked_mul(std::mem::size_of::<Candidate>())
            .ok_or_else(|| Report::new(admission()))?;
        let bytes = u64::try_from(bytes).change_context_lazy(admission)?;
        let memory = self
            .inner
            .executor
            .reserve(nervix_execution::MemoryClass::Bulk, bytes.max(1))
            .await
            .change_context_lazy(admission)?;
        let mut copies = Vec::new();
        let mut located = None::<Candidate>;
        let mut ambiguous = false;
        for peer in peers {
            nervix_primitives::task::consume_budget().await;
            let request = PartitionTransitionRequest::Locate {
                subject: PartitionClaimSubject {
                    domain: domain.clone(),
                    entity: entity.clone(),
                    epoch: transition.epoch,
                    holder: peer,
                    claimant: transition.unit,
                },
                fingerprint: key.fingerprint(),
            };
            let kind = ClaimRequestKind::reading(entity);
            match self.send_partition_request(request, kind).await? {
                PartitionTransitionAnswer::Located(Some(location)) => {
                    let candidate = Candidate {
                        unit: peer,
                        epoch: location.origin.map(|origin| origin.epoch),
                        current: !transition.current.is_inherited() && peer == transition.unit,
                    };
                    copies.push(candidate);
                    let rank = (candidate.current, candidate.epoch);
                    match located {
                        Some(previous) if (previous.current, previous.epoch) > rank => {}
                        Some(previous) if (previous.current, previous.epoch) == rank => {
                            ambiguous = true;
                        }
                        _ => {
                            located = Some(candidate);
                            ambiguous = false;
                        }
                    }
                }
                PartitionTransitionAnswer::Located(None) => {}
                _ => {
                    return Err(Report::new(PartitionClaimError::UnexpectedAnswer {
                        entity: entity.clone(),
                        unit: peer,
                    }));
                }
            }
        }
        if ambiguous {
            return Err(Report::new(PartitionClaimError::AmbiguousHolders {
                entity: entity.clone(),
                fingerprint: key.fingerprint(),
            }));
        }
        let Some(winner) = located else {
            return Ok(None);
        };
        // A holder confirms a forget only after a save, which takes its room from this memory class.
        // A lookup that kept its own meanwhile could hold up the very save it waits for.
        drop(memory);
        // The newer admitted origin has already installed this state. Lower-epoch retained copies
        // cannot be authoritative again; dropping them leaves that complete winner in place.
        for copy in copies {
            nervix_primitives::task::consume_budget().await;
            if copy.unit == winner.unit {
                continue;
            }
            let subject = PartitionClaimSubject {
                domain: domain.clone(),
                entity: entity.clone(),
                epoch: transition.epoch,
                holder: copy.unit,
                claimant: transition.unit,
            };
            self.request_partition_forget(
                &subject,
                &ForgetPage::of(key, copy.unit),
                ForgetAwaitedBy::Claim,
            )
            .await?;
        }
        Ok(Some(winner.unit))
    }

    /// Reads the catalog of `transition`'s unit: every key each other unit of the previous count
    /// holds that the current count places in this unit, with the unit that holds it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a unit reads its partition catalog once per transition, again only after a \
                      failed read"
        )
    )]
    pub(super) async fn read_partition_catalog(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        transition: &UnitPartitionTransition,
    ) -> error_stack::Result<ReadCatalog, PartitionClaimError> {
        let mut catalog = ReadCatalog::default();
        for peer in transition.catalog_peers() {
            let mut after = None;
            loop {
                nervix_primitives::task::consume_budget().await;
                let request = PartitionTransitionRequest::CatalogShard {
                    subject: PartitionClaimSubject {
                        domain: domain.clone(),
                        entity: entity.clone(),
                        epoch: transition.epoch,
                        holder: peer,
                        claimant: transition.unit,
                    },
                    after,
                };
                let kind = ClaimRequestKind::reading(entity);
                let answer = self.send_partition_request(request, kind).await?;
                let PartitionTransitionAnswer::CatalogShard(shard) = answer else {
                    return Err(Report::new(PartitionClaimError::UnexpectedAnswer {
                        entity: entity.clone(),
                        unit: peer,
                    }));
                };
                for listed in shard.keys {
                    let key = BranchKey::from_remote_key(listed.key).change_context_lazy(|| {
                        PartitionClaimError::CatalogKey {
                            entity: entity.clone(),
                            unit: peer,
                        }
                    })?;
                    let Some(key) = key else {
                        return Err(Report::new(PartitionClaimError::CatalogKey {
                            entity: entity.clone(),
                            unit: peer,
                        }));
                    };
                    catalog.insert(listed.fingerprint, CatalogedKey { key, holder: peer });
                }
                match shard.next {
                    Some(next) => after = Some(next),
                    None => break,
                }
            }
        }
        Ok(catalog)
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
            PartitionClaimError::AmbiguousHolders { .. } => {
                // Any unit of the entity may hold a copy of the key, so the step waits for what
                // any of them publishes.
                let Some(execution) = self.inner.executions.get(domain) else {
                    // No revision of the domain is installed here: the next one names the units.
                    return ClaimStepWait::Revision;
                };
                let Some(node) = execution.revision.nodes.get(entity) else {
                    return ClaimStepWait::Revision;
                };
                ClaimStepWait::Holders(node.units.keys().copied().collect())
            }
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
            let wait = if self.is_local_node(&owner) {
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

/// Whether a released checkpoint could not be fetched because its holder's node no longer serves the
/// placement it was released under.
fn released_state_is_gone(error: &Report<PartitionClaimError>) -> bool {
    if let Some(request) = error.downcast_ref::<RequestError>() {
        return request.is_stream_precondition_change();
    }
    matches!(
        error.downcast_ref::<RemoteOperationFailure>(),
        Some(RemoteOperationFailure::Unavailable { .. })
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

#[cfg(test)]
mod tests {
    use nervix_interconnect::Transport;
    use nervix_models::{DeduplicatorName, FieldName, ModelName};
    use nervix_primitives::sync::mpsc;

    use super::*;
    use crate::{
        runtime::{
            parametrizer_partition::follower_tests::OwnerAndFollower,
            test_fixtures::{
                attach_loopback_cluster, domain, install_test_domain_revision, named,
                place_test_units, test_execution_revision,
            },
        },
        runtime_schema::RuntimeValue,
    };

    fn tenant(name: &str) -> BranchKey {
        BranchKey::from_fields([(
            FieldName::parse("tenant").assured("the test uses a valid field name"),
            RuntimeValue::String(name.to_string()),
        )])
        .assured("one field forms a branch key")
    }

    /// A placement holds a shared stream while its partition claims the key from another one. The
    /// holder of a processor's or a relay's state may need such a stream to report activity before
    /// it answers. So the two claims must not take streams from each other, and travel as different
    /// requests. Each node here answers only the one it should get.
    #[nervix_primitives::test]
    async fn a_claim_on_a_partition_and_a_claim_on_state_travel_as_different_requests() {
        let nodes = OwnerAndFollower::start().await;
        let not_held = || PartitionTransitionResponse {
            result: Ok(PartitionTransitionAnswer::Claim(
                PartitionClaimOutcome::NotHeld,
            )),
        };
        nodes
            .owner
            .transport
            .register_handler::<BranchClaimRequest, _, _>(move |_context, _request| async move {
                not_held()
            })
            .assured("the fixture registers no handler for a claim");
        nodes
            .follower
            .transport
            .register_handler::<StateClaimRequest, _, _>(move |_context, _request| async move {
                not_held()
            })
            .assured("the fixture registers no handler for a claim");

        let on_the_partition = PartitionClaimSubject {
            domain: domain("default"),
            entity: NodeRef::new(ModelKind::Parametrizer, named::<ModelName>("by_tenant")),
            epoch: PartitionEpochNumber::FIRST,
            holder: Unit::SINGLE,
            claimant: Unit::partition(1),
        };
        let on_the_state = PartitionClaimSubject {
            entity: NodeRef::new(ModelKind::Relay, named::<ModelName>("tenant_events")),
            ..on_the_partition.clone()
        };
        for (claimant, subject) in [
            (&nodes.follower, on_the_partition),
            (&nodes.owner, on_the_state),
        ] {
            let outcome = claimant
                .runtime
                .request_partition_release(
                    &subject,
                    &tenant("acme"),
                    PartitionReleaseTime::WorkFinished,
                )
                .await
                .expect("the node that owns the unit answers this kind of claim");
            assert_eq!(outcome, PartitionClaimOutcome::NotHeld);
        }
    }

    /// A step of a claim on a processor waits for what other processors do, so it must not keep a
    /// stream from the steps that wait for nothing. A forget that a claim or input waits for must
    /// not wait behind the ones nothing waits for either.
    #[test]
    fn a_step_travels_as_the_request_its_holder_and_what_waits_for_it_call_for() {
        let entity = |kind| NodeRef::new(kind, named::<ModelName>("totals"));
        let every = [
            ForgetAwaitedBy::Claim,
            ForgetAwaitedBy::HolderInput,
            ForgetAwaitedBy::Transition,
        ];

        let partition = entity(ModelKind::Parametrizer);
        assert_eq!(
            ClaimRequestKind::reading(&partition),
            ClaimRequestKind::Partition
        );
        assert_eq!(
            ClaimRequestKind::releasing(&partition),
            ClaimRequestKind::Partition
        );
        assert_eq!(
            every.map(|awaited_by| ClaimRequestKind::forgetting(&partition, awaited_by)),
            [ClaimRequestKind::Partition; 3]
        );

        let relay = entity(ModelKind::Relay);
        assert_eq!(ClaimRequestKind::reading(&relay), ClaimRequestKind::State);
        assert_eq!(ClaimRequestKind::releasing(&relay), ClaimRequestKind::State);
        assert_eq!(
            every.map(|awaited_by| ClaimRequestKind::forgetting(&relay, awaited_by)),
            [ClaimRequestKind::State; 3]
        );

        for kind in [
            ModelKind::Correlator,
            ModelKind::Deduplicator,
            ModelKind::Inferencer,
            ModelKind::Reorderer,
            ModelKind::WasmProcessor,
            ModelKind::WindowProcessor,
        ] {
            let processor = entity(kind);
            assert_eq!(
                ClaimRequestKind::reading(&processor),
                ClaimRequestKind::State
            );
            assert_eq!(
                ClaimRequestKind::releasing(&processor),
                ClaimRequestKind::Processor
            );
            assert_eq!(
                every.map(|awaited_by| ClaimRequestKind::forgetting(&processor, awaited_by)),
                [
                    ClaimRequestKind::Processor,
                    ClaimRequestKind::Processor,
                    ClaimRequestKind::ProcessorForget
                ]
            );
        }
    }

    /// Has `peer` name each request of type `M` it is sent in `arrivals`, and answer it.
    fn name_arrivals_of<M>(peer: &Transport, arrivals: &mpsc::Sender<&'static str>)
    where
        M: InterconnectRequest<Response = PartitionTransitionResponse>,
    {
        let arrivals = arrivals.clone();
        peer.register_handler::<M, _, _>(move |_context, _request| {
            let arrivals = arrivals.clone();
            async move {
                arrivals
                    .send(M::NAME)
                    .await
                    .assured("the test reads every arrival");
                PartitionTransitionResponse {
                    result: Ok(PartitionTransitionAnswer::Forgotten),
                }
            }
        })
        .assured("the fixture registers no handler for a claim");
    }

    /// The owner of a holding unit answers all four requests alike, so only the request that
    /// arrives shows which streams the step took.
    #[nervix_primitives::test]
    async fn every_kind_of_step_reaches_the_holders_node_as_its_own_request() {
        let nodes = OwnerAndFollower::start().await;
        let (arrivals, mut arrived) = mpsc::channel(1);
        name_arrivals_of::<BranchClaimRequest>(&nodes.follower.transport, &arrivals);
        name_arrivals_of::<StateClaimRequest>(&nodes.follower.transport, &arrivals);
        name_arrivals_of::<ProcessorClaimRequest>(&nodes.follower.transport, &arrivals);
        name_arrivals_of::<ProcessorForgetRequest>(&nodes.follower.transport, &arrivals);

        let subject = PartitionClaimSubject {
            domain: domain("default"),
            entity: NodeRef::new(ModelKind::Relay, named::<ModelName>("tenant_events")),
            epoch: PartitionEpochNumber::FIRST,
            holder: Unit::SINGLE,
            claimant: Unit::partition(1),
        };
        for (kind, name) in [
            (ClaimRequestKind::Partition, BranchClaimRequest::NAME),
            (ClaimRequestKind::State, StateClaimRequest::NAME),
            (ClaimRequestKind::Processor, ProcessorClaimRequest::NAME),
            (
                ClaimRequestKind::ProcessorForget,
                ProcessorForgetRequest::NAME,
            ),
        ] {
            let step = PartitionTransitionRequest::Forget {
                subject: subject.clone(),
                keys: Vec::new(),
            };
            let answer = nodes
                .owner
                .runtime
                .send_partition_request(step, kind)
                .await
                .expect("the node that owns the unit answers");
            assert_eq!(answer, PartitionTransitionAnswer::Forgotten);
            assert_eq!(arrived.recv().await, Some(name));
        }
    }

    /// A holder stores once for all the keys of a request, so the keys it is asked to forget fill
    /// as few requests as their size allows. A key too large to share a request still gets one, and
    /// no request names keys of two holders.
    #[test]
    fn the_keys_a_holder_is_asked_to_forget_fill_as_few_requests_as_their_size_allows() {
        const HOLDER: Unit = Unit::partition(1);
        const OTHER_HOLDER: Unit = Unit::partition(2);
        let page = |holder: Unit, keys: &[&BranchKey]| {
            let mut named = Vec::with_capacity(keys.len());
            for key in keys {
                named.push(PartitionCatalogKey::from(*key));
            }
            ForgetPage {
                holder,
                keys: named,
            }
        };
        // A request of one mebibyte has room for three keys of this length.
        let [first, second, third, fourth] =
            ["a", "b", "c", "d"].map(|letter| tenant(&letter.repeat(10_000)));
        let oversized = tenant(&"o".repeat(40_000));
        let elsewhere = tenant("elsewhere");

        let mut pages = ForgetPages::new(&Executor::default());
        for key in [&first, &second, &third, &oversized, &fourth] {
            pages.add(key, HOLDER);
        }
        pages.add(&elsewhere, OTHER_HOLDER);
        assert_eq!(
            pages.into_pages(),
            vec![
                page(HOLDER, &[&first, &second, &third]),
                page(HOLDER, &[&oversized]),
                page(HOLDER, &[&fourth]),
                page(OTHER_HOLDER, &[&elsewhere]),
            ]
        );
        assert!(
            ForgetPages::new(&Executor::default())
                .into_pages()
                .is_empty(),
            "a unit that owes nothing sends nothing"
        );
    }

    /// A backup's copy can settle every claim of a unit at once, and all their forgets then wait for
    /// the end of the pause. So a forget that waits holds no request yet.
    #[test]
    fn a_forget_that_waits_for_the_end_of_a_copy_holds_no_request() {
        let runtime = Runtime::default();
        let subject = PartitionClaimSubject {
            domain: domain("payments"),
            entity: NodeRef::new(ModelKind::Deduplicator, named::<DeduplicatorName>("unique")),
            epoch: PartitionEpochNumber::FIRST.next(),
            holder: Unit::partition(1),
            claimant: Unit::partition(5),
        };
        let beta = ForgetPage::of(&tenant("beta"), subject.holder);
        let ended = CancellationToken::new();

        let awaited_by = ForgetAwaitedBy::Transition;
        let waiting =
            size_of_val(&runtime.forget_claimed_keys(&subject, &beta, awaited_by, &ended));
        let request = size_of_val(&runtime.request_partition_forget(&subject, &beta, awaited_by));

        assert!(
            waiting < request,
            "a waiting forget of {waiting} bytes holds its request of {request} bytes"
        );
    }

    #[test]
    fn inputs_park_until_the_catalog_is_read_and_a_key_no_peer_holds_begins_with_them_in_order() {
        let mut claimant = PartitionClaimant::new(8);
        let eta = tenant("eta");
        assert_eq!(
            claimant.admit(eta.clone(), 1),
            ClaimAdmission::Parked {
                start: ClaimStart::CatalogRead
            }
        );
        assert_eq!(
            claimant.admit(eta.clone(), 2),
            ClaimAdmission::Parked {
                start: ClaimStart::Nothing
            }
        );
        let resolutions = claimant.catalog_read(BTreeMap::new());
        assert_eq!(
            resolutions,
            vec![CatalogResolution::Begin {
                key: eta.clone(),
                inputs: VecDeque::from([1, 2])
            }]
        );
        assert!(!claimant.is_parked(&eta));
        assert_eq!(claimant.admit(tenant("acme"), 3), ClaimAdmission::Begin(3));
    }

    #[test]
    fn a_claimant_counts_the_keys_whose_input_waits_and_not_their_inputs() {
        let mut claimant = PartitionClaimant::new(8);
        let beta = tenant("beta");
        let xi = tenant("xi");
        assert_eq!(claimant.waiting(), 0);
        claimant.admit(beta.clone(), 1);
        claimant.admit(beta.clone(), 2);
        assert_eq!(
            claimant.waiting(),
            1,
            "a further input of a waiting key adds no key"
        );
        claimant.admit(xi.clone(), 3);
        assert_eq!(claimant.waiting(), 2);
        // The catalog names beta's holder: beta's input keeps waiting for its claim, while xi,
        // which no peer holds, begins with its input and waits no longer.
        claimant.catalog_read(BTreeMap::from([(beta.fingerprint(), Unit::partition(1))]));
        assert_eq!(claimant.waiting(), 1);
        assert_eq!(claimant.claiming(), 1);
        claimant.claim_settled(&beta);
        assert_eq!(claimant.waiting(), 0);
        assert_eq!(claimant.claiming(), 0);
    }

    #[test]
    fn a_key_a_peer_holds_is_claimed_once_and_its_input_runs_after_the_claim_in_arrival_order() {
        let mut claimant = PartitionClaimant::new(8);
        let beta = tenant("beta");
        claimant.catalog_read(BTreeMap::from([(beta.fingerprint(), Unit::partition(1))]));
        assert_eq!(
            claimant.admit(beta.clone(), 1),
            ClaimAdmission::Parked {
                start: ClaimStart::Claim {
                    holder: Unit::partition(1)
                }
            }
        );
        assert_eq!(
            claimant.admit(beta.clone(), 2),
            ClaimAdmission::Parked {
                start: ClaimStart::Nothing
            }
        );
        assert_eq!(
            claimant.claiming(),
            1,
            "the key's claim from its holder is in flight"
        );
        assert_eq!(claimant.claim_settled(&beta), VecDeque::from([1, 2]));
        assert_eq!(claimant.claiming(), 0);
        // The settled key no longer names a holder, so its next input begins at once.
        assert_eq!(claimant.admit(beta, 3), ClaimAdmission::Begin(3));
    }

    #[test]
    fn a_catalog_read_claims_every_parked_key_a_peer_holds_and_begins_the_others() {
        let mut claimant = PartitionClaimant::new(8);
        let beta = tenant("beta");
        let eta = tenant("eta");
        claimant.admit(beta.clone(), 1);
        claimant.admit(eta.clone(), 2);
        let resolutions =
            claimant.catalog_read(BTreeMap::from([(beta.fingerprint(), Unit::partition(5))]));
        assert_eq!(
            resolutions,
            vec![
                CatalogResolution::Claim {
                    key: beta.clone(),
                    holder: Unit::partition(5)
                },
                CatalogResolution::Begin {
                    key: eta,
                    inputs: VecDeque::from([2])
                }
            ]
        );
        assert!(claimant.is_parked(&beta));
        assert_eq!(claimant.claiming(), 1);
        assert_eq!(claimant.claim_settled(&beta), VecDeque::from([1]));
    }

    #[test]
    fn a_key_that_is_asked_for_settles_as_one_with_input_does_and_takes_no_place() {
        let mut claimant = PartitionClaimant::new(1);
        let beta = tenant("beta");
        let eta = tenant("eta");
        assert_eq!(claimant.demand(beta.clone()), Some(ClaimStart::CatalogRead));
        for key in [&beta, &eta] {
            assert_eq!(
                claimant.demand(key.clone()),
                Some(ClaimStart::Nothing),
                "the catalog that is being read answers for every key"
            );
            assert!(claimant.is_moving(key));
        }
        assert!(!claimant.is_full(), "only inputs count toward the bound");
        assert_eq!(
            claimant.catalog_read(BTreeMap::from([(beta.fingerprint(), Unit::partition(1))])),
            vec![
                CatalogResolution::Claim {
                    key: beta.clone(),
                    holder: Unit::partition(1)
                },
                CatalogResolution::Begin {
                    key: eta.clone(),
                    inputs: VecDeque::new()
                }
            ]
        );
        assert!(!claimant.is_moving(&eta));
        assert_eq!(
            claimant.admit(beta.clone(), 1),
            ClaimAdmission::Parked {
                start: ClaimStart::Nothing
            },
            "an input waits behind the claim that was asked for"
        );
        assert!(claimant.is_full());
        assert_eq!(claimant.claim_settled(&beta), VecDeque::from([1]));
        assert!(!claimant.is_moving(&beta));
        for key in [beta, eta] {
            assert_eq!(claimant.demand(key), None, "no unit holds the key any more");
        }
    }

    #[test]
    fn a_key_whose_holder_is_known_or_can_be_looked_up_is_asked_for_directly() {
        let beta = tenant("beta");
        let mut cataloged = PartitionClaimant::<u64>::new(1);
        cataloged.catalog_read(BTreeMap::from([(beta.fingerprint(), Unit::partition(1))]));
        assert_eq!(
            cataloged.demand(beta.clone()),
            Some(ClaimStart::Claim {
                holder: Unit::partition(1)
            })
        );
        assert_eq!(
            cataloged.demand(beta.clone()),
            Some(ClaimStart::Nothing),
            "a claim in flight is not begun twice"
        );

        let mut inherited = PartitionClaimant::<u64>::new(1);
        inherited.catalog = ClaimCatalog::Lookup;
        assert_eq!(inherited.demand(beta.clone()), Some(ClaimStart::Locate));
        assert_eq!(inherited.demand(beta.clone()), Some(ClaimStart::Nothing));
        assert_eq!(
            inherited.located(beta.clone(), None),
            CatalogResolution::Begin {
                key: beta.clone(),
                inputs: VecDeque::new()
            }
        );
        assert!(!inherited.is_moving(&beta));
    }

    #[test]
    fn the_bound_counts_every_parked_input_and_releases_as_keys_resolve() {
        let mut claimant = PartitionClaimant::new(2);
        let beta = tenant("beta");
        claimant.admit(beta.clone(), 1);
        assert!(!claimant.is_full());
        claimant.admit(tenant("kappa"), 2);
        assert!(claimant.is_full());
        claimant.catalog_read(BTreeMap::new());
        assert!(!claimant.is_full());
    }

    #[test]
    fn a_failed_catalog_read_is_started_again_by_the_next_unresolved_input() {
        let mut claimant = PartitionClaimant::new(4);
        claimant.admit(tenant("beta"), 1);
        assert!(claimant.catalog_failed());
        assert!(!claimant.catalog_failed());
        assert_eq!(
            claimant.admit(tenant("lambda"), 2),
            ClaimAdmission::Parked {
                start: ClaimStart::CatalogRead
            }
        );
    }

    #[test]
    fn a_claim_that_is_given_up_returns_its_input_and_leaves_the_key_with_its_holder() {
        let beta = tenant("beta");
        let eta = tenant("eta");
        let holder = Unit::partition(1);
        let mut cataloged = PartitionClaimant::new(2);
        cataloged.catalog_read(BTreeMap::from([(beta.fingerprint(), holder)]));
        cataloged.admit(beta.clone(), 1);
        cataloged.admit(beta.clone(), 2);
        assert!(cataloged.is_full());
        assert_eq!(cataloged.claim_abandoned(&beta), VecDeque::from([1, 2]));
        assert!(!cataloged.is_full());
        assert!(!cataloged.is_moving(&beta));
        assert_eq!(
            cataloged.admit(beta.clone(), 3),
            ClaimAdmission::Parked {
                start: ClaimStart::Claim { holder }
            },
            "the key does not begin here without the state its holder has"
        );

        let mut inherited = PartitionClaimant::new(4);
        inherited.catalog = ClaimCatalog::Lookup;
        inherited.admit(beta.clone(), 1);
        inherited.admit(eta.clone(), 2);
        assert_eq!(inherited.claim_abandoned(&beta), VecDeque::from([1]));
        assert!(
            inherited.is_parked(&eta),
            "input of another key goes on waiting"
        );
        assert_eq!(
            inherited.admit(beta, 3),
            ClaimAdmission::Parked {
                start: ClaimStart::Locate
            }
        );
    }

    #[test]
    fn a_catalog_that_is_given_up_returns_the_input_that_waits_for_it_alone() {
        let mut claimant = PartitionClaimant::new(8);
        let beta = tenant("beta");
        let eta = tenant("eta");
        let offered = tenant("zeta");
        claimant.admit(beta.clone(), 1);
        claimant.admit(eta.clone(), 2);
        claimant.admit(beta, 3);
        // A claim that its holder offered waits for no catalog.
        claimant.claim_offered(offered.clone(), Unit::partition(1));
        claimant.admit(offered.clone(), 4);
        assert_eq!(claimant.catalog_abandoned(), VecDeque::from([1, 3, 2]));
        assert_eq!(claimant.waiting(), 1);
        assert_eq!(claimant.claim_settled(&offered), VecDeque::from([4]));
        assert_eq!(
            claimant.admit(eta, 5),
            ClaimAdmission::Parked {
                start: ClaimStart::CatalogRead
            },
            "the next input asks every holder again"
        );
    }

    #[test]
    fn a_teardown_drains_every_parked_input_in_arrival_order() {
        let mut claimant = PartitionClaimant::new(4);
        claimant.admit(tenant("beta"), 1);
        claimant.admit(tenant("kappa"), 2);
        claimant.admit(tenant("beta"), 3);
        let drained = claimant.drain_parked();
        assert_eq!(
            drained,
            vec![
                (tenant("beta"), VecDeque::from([1, 3])),
                (tenant("kappa"), VecDeque::from([2]))
            ]
        );
        assert!(!claimant.is_full());
    }

    #[test]
    fn a_unit_that_ends_its_claims_one_by_one_settles_those_it_chooses_and_keeps_the_others_input()
    {
        let mut claimant = PartitionClaimant::new(4);
        let beta = tenant("beta");
        let zeta = tenant("zeta");
        claimant.catalog_read(BTreeMap::from([
            (beta.fingerprint(), Unit::partition(1)),
            (zeta.fingerprint(), Unit::partition(1)),
        ]));
        claimant.admit(beta.clone(), 1);
        claimant.admit(zeta.clone(), 2);
        claimant.admit(beta.clone(), 3);
        assert!(claimant.claims_any(|key| *key == beta));
        assert!(!claimant.claims_any(|key| *key == tenant("xi")));

        let mut settled = VecDeque::new();
        while let Some(CatalogedKey { key, holder }) = claimant.end_claim() {
            assert_eq!(holder, Unit::partition(1));
            if key == beta {
                settled.extend(claimant.claim_settled(&key));
            }
        }
        assert_eq!(settled, VecDeque::from([1, 3]));
        assert!(!claimant.claims_any(|_| true));
        assert_eq!(
            claimant.drain_parked(),
            vec![(zeta, VecDeque::from([2]))],
            "the input of a claim that ended unsettled stays parked"
        );
    }

    /// A unit can take back the input of keys before their claims settle, to refuse it. The claims go
    /// on: later input of the same keys waits for them as before, and no other key's input moves.
    #[test]
    fn input_taken_from_waiting_keys_frees_its_places_and_leaves_their_claims_in_flight() {
        let mut claimant = PartitionClaimant::new(2);
        let [beta, xi, zeta] = ["beta", "xi", "zeta"].map(tenant);
        claimant.catalog_read(BTreeMap::from(
            [&beta, &xi, &zeta].map(|key| (key.fingerprint(), Unit::partition(1))),
        ));
        claimant.admit(beta.clone(), 1);
        claimant.claim_installed(&beta);
        claimant.park_installed(beta.clone(), 2);
        claimant.park_installed(beta.clone(), 3);
        claimant.admit(zeta.clone(), 4);
        claimant.admit(xi.clone(), 5);
        assert!(claimant.is_full());

        assert_eq!(
            claimant.take_parked(|key| *key != zeta, |key| *key == beta),
            vec![1, 2, 3, 5]
        );
        assert!(
            !claimant.is_full(),
            "the input that was taken holds no place"
        );
        assert_eq!(claimant.claiming(), 3, "a claim goes on without its input");
        assert_eq!(claimant.waiting(), 3);

        claimant.park_installed(beta.clone(), 6);
        assert_eq!(claimant.installed_claim_settled(&beta), VecDeque::from([6]));
        assert_eq!(claimant.claim_settled(&xi), VecDeque::new());
        assert_eq!(claimant.claim_settled(&zeta), VecDeque::from([4]));
        assert!(!claimant.is_full());
        assert_eq!(claimant.waiting(), 0);
    }

    #[test]
    fn a_read_catalog_names_a_keys_holder_until_the_key_is_claimed_or_its_holder_is_dropped() {
        let mut claimant = PartitionClaimant::new(4);
        let beta = tenant("beta");
        let zeta = tenant("zeta");
        assert!(!claimant.has_read_catalog());
        assert_eq!(claimant.unclaimed_holder(&beta), None);
        claimant.catalog_read(BTreeMap::from([
            (beta.fingerprint(), Unit::partition(1)),
            (zeta.fingerprint(), Unit::partition(2)),
        ]));
        assert!(claimant.has_read_catalog());
        assert_eq!(claimant.unclaimed_holder(&beta), Some(Unit::partition(1)));
        assert_eq!(claimant.unclaimed_holder(&zeta), Some(Unit::partition(2)));
        assert_eq!(claimant.unclaimed_holder(&tenant("xi")), None);

        claimant.admit(beta.clone(), 1);
        assert_eq!(
            claimant.unclaimed_holder(&beta),
            None,
            "a claim in flight settles with its holder itself"
        );
        claimant.claim_settled(&beta);
        assert_eq!(claimant.unclaimed_holder(&beta), None);

        claimant.drop_holder(&zeta);
        assert_eq!(claimant.unclaimed_holder(&zeta), None);
        // No unit keeps the key any more, so its next input begins it here.
        assert_eq!(claimant.admit(zeta, 2), ClaimAdmission::Begin(2));
    }

    #[test]
    fn an_installed_keys_input_gives_its_place_to_other_keys_and_has_a_bound_of_its_own() {
        let mut claimant = PartitionClaimant::new(1);
        let beta = tenant("beta");
        let zeta = tenant("zeta");
        claimant.catalog_read(BTreeMap::from([
            (beta.fingerprint(), Unit::partition(1)),
            (zeta.fingerprint(), Unit::partition(1)),
        ]));
        claimant.admit(beta.clone(), 1);
        assert!(
            claimant.is_full(),
            "a key being claimed fills the only place"
        );
        claimant.claim_installed(&beta);
        assert!(!claimant.is_full(), "an installed key gives its place back");

        claimant.admit(zeta.clone(), 2);
        assert!(claimant.is_full(), "another key's claim takes the place");
        assert_eq!(claimant.installed_claim_settled(&beta), VecDeque::from([1]));
        assert!(
            claimant.is_full(),
            "settling an installed key frees no place of a key being claimed"
        );

        claimant.claim_installed(&zeta);
        assert!(!claimant.is_full());
        claimant.park_installed(zeta.clone(), 3);
        assert!(
            claimant.is_full(),
            "more input of installed keys than the capacity stops the unit as well"
        );
        assert_eq!(
            claimant.installed_claim_settled(&zeta),
            VecDeque::from([2, 3])
        );
        assert!(!claimant.is_full());
    }

    #[test]
    fn both_kinds_of_parked_input_together_never_exceed_twice_the_capacity() {
        let mut claimant = PartitionClaimant::new(2);
        let beta = tenant("beta");
        let zeta = tenant("zeta");
        claimant.catalog_read(BTreeMap::from([
            (beta.fingerprint(), Unit::partition(1)),
            (zeta.fingerprint(), Unit::partition(1)),
        ]));
        claimant.admit(beta.clone(), 1);
        claimant.claim_installed(&beta);
        claimant.park_installed(beta.clone(), 2);
        claimant.admit(zeta.clone(), 3);
        assert!(!claimant.is_full(), "each kind is still within its bound");
        claimant.park_installed(beta.clone(), 4);
        assert!(claimant.is_full(), "four inputs are twice the capacity");
        claimant.claim_installed(&zeta);
        assert!(
            claimant.is_full(),
            "a further installed claim adds no input and frees no place"
        );
        assert_eq!(
            claimant.installed_claim_settled(&beta),
            VecDeque::from([1, 2, 4])
        );
        assert!(!claimant.is_full());
        assert_eq!(
            claimant.drain_parked(),
            vec![(zeta, VecDeque::from([3]))],
            "a teardown ends the input of installed keys with the rest"
        );
        assert!(!claimant.is_full());
    }

    #[test]
    fn input_that_parks_after_the_unit_lost_an_installed_key_again_is_released_with_the_rest() {
        let mut claimant = PartitionClaimant::new(1);
        let beta = tenant("beta");
        claimant.catalog_read(BTreeMap::from([(beta.fingerprint(), Unit::partition(1))]));
        claimant.admit(beta.clone(), 1);
        claimant.claim_installed(&beta);
        // The partition ended the key's branch here before its claim settled, so its next input is
        // admitted as that of a key the unit does not hold.
        claimant.admit(beta.clone(), 2);
        assert!(claimant.is_full());
        assert_eq!(
            claimant.installed_claim_settled(&beta),
            VecDeque::from([1, 2])
        );
        assert!(!claimant.is_full());
    }

    #[test]
    fn a_cataloged_key_claimed_before_its_input_parks_that_input_until_the_claim_settles() {
        let mut claimant = PartitionClaimant::new(4);
        assert!(claimant.start_catalog_read());
        assert!(
            !claimant.start_catalog_read(),
            "one catalog read runs at a time"
        );
        let beta = tenant("beta");
        claimant.catalog_read(BTreeMap::from([(beta.fingerprint(), Unit::partition(1))]));
        assert!(claimant.begin_claim(&beta, Unit::partition(1)));
        assert!(
            !claimant.begin_claim(&beta, Unit::partition(1)),
            "a key is claimed once at a time"
        );
        assert_eq!(
            claimant.admit(beta.clone(), 1),
            ClaimAdmission::Parked {
                start: ClaimStart::Nothing
            },
            "input of a key being claimed waits for the claim it did not start"
        );
        assert_eq!(claimant.claim_settled(&beta), VecDeque::from([1]));
        assert!(
            !claimant.begin_claim(&beta, Unit::partition(1)),
            "a settled key is not claimed again"
        );
        assert!(
            !claimant.begin_claim(&tenant("eta"), Unit::partition(1)),
            "a key the catalog does not name is not claimed"
        );
    }

    /// A step whose holder's owner left the cluster waits for the domain's next installed
    /// revision, which names the unit's next owner, with no timer, and is taken again once it
    /// arrives. A step this node could not send at all, having no interconnect, fails at once:
    /// nothing announces an interconnect, which a node attaches as it joins.
    #[nervix_primitives::test]
    async fn a_step_whose_owner_left_is_taken_again_with_the_next_revision() {
        use futures_util::FutureExt as _;
        use nervix_models::{DomainName, ModelKind, ModelName};
        use nervix_primitives::sync::atomic::{AtomicU64, Ordering};

        let runtime = Runtime::default();
        let domain = DomainName::parse("claims").assured("the test domain name is valid");
        crate::runtime::install_unpaced_test_domain(&runtime, &domain);
        let entity = NodeRef::new(
            ModelKind::Deduplicator,
            ModelName::parse("distinct").assured("the test entity name is valid"),
        );
        let attempts = AtomicU64::new(0);
        let ended = CancellationToken::new();
        let mut step = Box::pin(runtime.until_partition_step(&domain, &entity, &ended, || {
            let attempt = attempts.fetch_add(1, Ordering::SeqCst);
            let entity = entity.clone();
            async move {
                if attempt == 0 {
                    Err(Report::new(PartitionClaimError::Request {
                        entity,
                        unit: Unit::partition(1),
                    })
                    .attach_printable(nervix_interconnect::RetryEnd::MemberLeft))
                } else {
                    Ok(attempt)
                }
            }
        }));
        assert!(
            step.as_mut().now_or_never().is_none(),
            "the failed step waits for what can end its failure"
        );
        assert_eq!(attempts.load(Ordering::SeqCst), 1);

        runtime.announce_installed_revision(&domain);
        let taken = step.await;
        assert!(
            matches!(taken, Some(Ok(1))),
            "the next installed revision takes the step again, found {taken:?}"
        );
        assert_eq!(attempts.load(Ordering::SeqCst), 2);

        let unsent = runtime
            .until_partition_step(&domain, &entity, &ended, || {
                let entity = entity.clone();
                async move {
                    Err::<(), _>(Report::new(PartitionClaimError::Request {
                        entity,
                        unit: Unit::partition(1),
                    }))
                }
            })
            .now_or_never();
        assert!(
            matches!(unsent, Some(Some(Err(_)))),
            "a step this node cannot send fails at once, found {unsent:?}"
        );
    }

    /// Membership can drop a holder's owner for a moment and list it again while it stays the
    /// owner, and then no revision follows. A request to that owner and the fetch of a checkpoint
    /// it released are both taken again once it is back.
    #[nervix_primitives::test]
    async fn a_step_whose_owner_is_back_is_taken_again_without_a_revision() {
        use futures_util::FutureExt as _;
        use nervix_models::ModelKind;
        use nervix_primitives::sync::atomic::{AtomicU64, Ordering};

        let runtime = Runtime::default();
        let local = named::<ClusterNodeName>("node-1");
        let owner = named::<ClusterNodeName>("node-2");
        attach_loopback_cluster(&runtime, &local).await;
        let transport = runtime
            .inner
            .remote_dispatcher
            .load_full()
            .assured("joining the loopback cluster attached the dispatcher")
            .interconnect
            .clone();
        let domain = domain("claims");
        crate::runtime::install_unpaced_test_domain(&runtime, &domain);
        let entity = NodeRef::new(ModelKind::Deduplicator, named::<ModelName>("distinct"));
        let holder = Unit::partition(1);
        let mut revision = test_execution_revision(&domain, Vec::new());
        place_test_units(&mut revision, &entity, [holder], &owner);
        install_test_domain_revision(&runtime, &domain, revision, Default::default());

        let unanswered = PartitionClaimError::Request {
            entity: entity.clone(),
            unit: holder,
        };
        let unfetched = PartitionClaimError::Fetch {
            unit: holder,
            branch: BranchScope::from(&Some(tenant("alpha"))),
        };
        for failure in [unanswered, unfetched] {
            let step_name = failure.to_string();
            transport.replace_live_nodes(&BTreeSet::from([local.clone()]));
            let mut failure = Some(failure);
            let attempts = AtomicU64::new(0);
            let ended = CancellationToken::new();
            let mut step =
                std::pin::pin!(runtime.until_partition_step(&domain, &entity, &ended, || {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    std::future::ready(match failure.take() {
                        Some(failure) => Err(Report::new(failure)
                            .attach_printable(nervix_interconnect::RetryEnd::MemberLeft)),
                        None => Ok(()),
                    })
                }));
            assert!(
                step.as_mut().now_or_never().is_none(),
                "the step waits while the owner is away: {step_name}"
            );
            assert_eq!(attempts.load(Ordering::SeqCst), 1);

            transport.replace_live_nodes(&BTreeSet::from([local.clone(), owner.clone()]));
            let taken = step.as_mut().now_or_never();
            assert!(
                matches!(taken, Some(Some(Ok(())))),
                "the owner's return takes the step again, found {taken:?}: {step_name}"
            );
            assert_eq!(attempts.load(Ordering::SeqCst), 2);
        }
        transport
            .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
            .await;
    }

    /// A planned move takes the holding unit a step waits for to another node. From then on that
    /// node says when the unit can answer, and what the former owner publishes says nothing.
    #[nervix_primitives::test]
    async fn a_step_whose_holder_moved_waits_for_what_the_holders_next_owner_publishes() {
        use futures_util::FutureExt as _;
        use nervix_interconnect::RemoteOperationSubject;
        use nervix_primitives::sync::atomic::{AtomicU64, Ordering};

        use crate::runtime::{
            DomainRoutingSnapshot,
            partition_holdings::HoldingsTracker,
            test_fixtures::{
                install_test_domain_revision, place_test_units, test_execution_revision,
            },
        };

        const HOLDER: Unit = Unit::partition(1);
        let nodes = OwnerAndFollower::start().await;
        let runtime = &nodes.owner.runtime;
        let domain = domain("default");
        let entity = NodeRef::new(ModelKind::Relay, named::<ModelName>("profiles"));
        let place_holder_on = |node: &str| {
            let mut revision = test_execution_revision(&domain, Vec::new());
            place_test_units(&mut revision, &entity, [HOLDER], &named(node));
            install_test_domain_revision(
                runtime,
                &domain,
                revision,
                DomainRoutingSnapshot::default(),
            );
        };

        let attempts = AtomicU64::new(0);
        let ended = CancellationToken::new();
        place_holder_on("node-2");
        let mut step =
            std::pin::pin!(runtime.until_partition_step(&domain, &entity, &ended, || {
                attempts.fetch_add(1, Ordering::SeqCst);
                std::future::ready(Err::<(), _>(Report::new(PartitionClaimError::Refused {
                    entity: entity.clone(),
                    unit: HOLDER,
                    failure: RemoteOperationFailure::not_ready(RemoteOperationSubject::entity(
                        &domain,
                        ModelKind::Relay,
                        entity.identifier.clone(),
                    )),
                })))
            }));
        assert!(
            step.as_mut().now_or_never().is_none(),
            "the refused step waits for the holder's owner"
        );

        place_holder_on("node-1");
        assert!(
            step.as_mut().now_or_never().is_none(),
            "the holder's next owner refuses the step as well"
        );
        let refused = attempts.load(Ordering::SeqCst);

        let _holdings = HoldingsTracker::begin(
            runtime,
            DomainNodeUnitRef::new(entity.clone().in_domain(&domain), HOLDER),
            &UnitPartitionTransition {
                parametrizer: named("by_tenant"),
                epoch: PartitionEpochNumber::FIRST.next(),
                current: RelayPartitioning::Whole,
                previous: RelayPartitioning::Whole,
                holding: BTreeSet::new(),
                unit: HOLDER,
            },
            [],
        );
        assert!(step.as_mut().now_or_never().is_none());
        assert!(
            attempts.load(Ordering::SeqCst) > refused,
            "what the holder's next owner publishes takes the step again"
        );
    }

    #[test]
    fn a_failed_catalog_read_can_start_again_without_waiting_input() {
        let mut claimant = PartitionClaimant::<u64>::new(4);
        assert!(claimant.start_catalog_read());
        assert!(claimant.catalog_failed());
        assert!(claimant.start_catalog_read());
    }

    #[test]
    fn a_unit_belongs_to_the_counts_that_schedule_it() {
        let partitions = |count: u16| {
            nervix_models::ResolvedParametrizerPartitions::Direct(
                std::num::NonZeroU16::new(count).assured("the test counts are positive"),
            )
        };
        let changing = |previous, current, unit| UnitPartitionTransition {
            parametrizer: ParametrizerName::parse("by_tenant")
                .assured("the test parametrizer name is valid"),
            epoch: PartitionEpochNumber::FIRST.next(),
            current: RelayPartitioning::of_partitions(partitions(current)),
            previous: RelayPartitioning::of_partitions(partitions(previous)),
            holding: BTreeSet::new(),
            unit: Unit::partition(unit),
        };
        assert!(changing(8, 4, 3).is_current_unit());
        assert!(changing(8, 4, 3).is_previous_unit());
        assert!(!changing(8, 4, 5).is_current_unit());
        assert!(changing(8, 4, 5).is_previous_unit());
        assert!(changing(4, 8, 5).is_current_unit());
        assert!(!changing(4, 8, 5).is_previous_unit());
    }

    #[test]
    fn a_unit_misplaces_exactly_the_keys_the_current_count_places_elsewhere() {
        let partitions = |count: u16| {
            nervix_models::ResolvedParametrizerPartitions::Direct(
                std::num::NonZeroU16::new(count).assured("the test counts are positive"),
            )
        };
        let transition = UnitPartitionTransition {
            parametrizer: ParametrizerName::parse("by_tenant")
                .assured("the test parametrizer name is valid"),
            epoch: PartitionEpochNumber::FIRST.next(),
            current: RelayPartitioning::of_partitions(partitions(8)),
            previous: RelayPartitioning::of_partitions(partitions(4)),
            holding: BTreeSet::new(),
            unit: Unit::partition(1),
        };
        let beta = Some(tenant("beta"));
        let gamma = Some(tenant("gamma"));
        // Under eight partitions beta lands in partition 5 and gamma in partition 1.
        assert!(transition.misplaces(&beta));
        assert_eq!(
            transition.target_of(&beta),
            Some(KeyPartitionTarget::Known(Unit::partition(5)))
        );
        assert!(!transition.misplaces(&gamma));
        assert!(!transition.misplaces(&None));
        assert_eq!(
            transition.catalog_peers(),
            vec![Unit::partition(0), Unit::partition(2), Unit::partition(3)]
        );
    }

    #[test]
    fn a_lingering_holding_unit_joins_the_transitions_units_and_peers() {
        let inherited = |count: u16| {
            nervix_models::ResolvedParametrizerPartitions::Inherited(
                std::num::NonZeroU16::new(count).assured("the test counts are positive"),
            )
        };
        let transition = |unit| UnitPartitionTransition {
            parametrizer: ParametrizerName::parse("by_tenant")
                .assured("the test parametrizer name is valid"),
            epoch: PartitionEpochNumber::FIRST.next().next(),
            current: RelayPartitioning::of_partitions(inherited(8)),
            previous: RelayPartitioning::of_partitions(inherited(4)),
            holding: BTreeSet::from([Unit::SINGLE]),
            unit,
        };
        let single = transition(Unit::SINGLE);
        assert!(!single.is_current_unit());
        assert!(single.is_previous_unit());
        assert!(single.misplaces(&Some(tenant("quiet"))));
        assert!(single.units().contains(&Unit::SINGLE));
        assert_eq!(single.units().len(), 9);
        assert_eq!(
            single.catalog_peers(),
            vec![
                Unit::partition(0),
                Unit::partition(1),
                Unit::partition(2),
                Unit::partition(3),
            ]
        );

        let claimant = transition(Unit::partition(6));
        assert!(claimant.is_current_unit());
        assert!(!claimant.is_previous_unit());
        assert!(claimant.units().contains(&Unit::SINGLE));
        assert!(claimant.catalog_peers().contains(&Unit::SINGLE));
    }
}
