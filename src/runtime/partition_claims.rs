//! The claims through which a unit of a branch-keyed entity takes over the keys a previous
//! partition count placed in another unit of the same entity.
//!
//! Layer: data plane.
//!
//! - **Owns.** A claimant unit's catalog of the keys other units hold for it, the input it parks
//!   for a key while that key is unresolved or claimed, the bound on that parked input, which
//!   claims are in flight and when a failed step is tried again; the requests a claimant sends to
//!   the owner of a holding unit (a release, a forget, a catalog page), which keys one forget
//!   names, and how each request fails.
//! - **Depends on.** Branch keys, execution-unit identity, the partition epoch an execution plan
//!   carries, the installed revision's unit owners and the interconnect claim exchange.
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
                  and to forget a key once each, again only after a failed attempt"
    )
)]

use std::collections::{BTreeMap, VecDeque};

use error_stack::{Report, ResultExt as _};
use indexmap::IndexMap;
use meticulous::OptionExt as _;
use nervix_execution::Executor;
use nervix_interconnect::{
    BranchClaimRequest, PartitionCatalogKey, PartitionClaimOutcome, PartitionClaimSubject,
    PartitionTransitionAnswer, PartitionTransitionRequest, RemoteOperationFailure,
    StateClaimRequest,
};
use nervix_models::{
    BranchKeyFingerprint, ClusterNodeName, DomainName, ModelKind, NodeRef, ParametrizerName,
    PartitionEpochNumber, Unit,
};
use nervix_primitives::time::Instant;

use super::{
    BranchKey, BranchScope, RelayPartitioning, Runtime, RuntimeReconnectBackoff,
    branch_key::BranchKeyPageBudget,
};
use crate::registry::ExecutionNode;

#[cfg(all(test, feature = "shuttle"))]
#[path = "partition_claims_shuttle_tests.rs"]
mod shuttle_tests;

/// The partition transition one unit of a branch-keyed processor executes in, as its plan carries
/// it: present only while keys placed under the parametrizer's previous count may lie outside their
/// partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct UnitPartitionTransition {
    pub(super) parametrizer: ParametrizerName,
    pub(super) epoch: PartitionEpochNumber,
    /// How the current count places keys.
    pub(super) current: RelayPartitioning,
    /// How the previous count placed them.
    pub(super) previous: RelayPartitioning,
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
            unit,
        })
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

    /// The units of the previous count other than this one: every unit that may hold a key this
    /// unit owns now, and so every unit this unit reads its catalog from.
    pub(super) fn catalog_peers(&self) -> Vec<Unit> {
        let mut peers = Vec::new();
        for unit in self.previous.units() {
            if unit != self.unit {
                peers.push(unit);
            }
        }
        peers
    }

    /// Whether the current count schedules this unit, rather than keeping it only because the
    /// previous count placed keys in it.
    pub(super) fn is_current_unit(&self) -> bool {
        self.current.units().contains(&self.unit)
    }

    /// Whether the previous count placed `key` in another unit, so it may still lie there.
    pub(super) fn may_lie_elsewhere(&self, key: &Option<BranchKey>) -> bool {
        if self.needs_key_lookup() {
            return key.is_some();
        }
        self.previous.places_outside(self.unit, key)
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
                let inputs = self.release(&key);
                CatalogResolution::Begin { key, inputs }
            }
        }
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

    /// Decides what one input for `key`, a key this unit does not hold, does next.
    pub(super) fn admit(&mut self, key: BranchKey, input: I) -> ClaimAdmission<I> {
        // A key with parked input, or with a claim in flight, settles all of its input at once.
        if self.parked.contains_key(&key) || self.claiming.contains_key(&key) {
            self.park(key, input);
            return ClaimAdmission::Parked {
                start: ClaimStart::Nothing,
            };
        }
        let start = match &self.catalog {
            ClaimCatalog::Lookup => ClaimStart::Locate,
            ClaimCatalog::Unread => {
                self.catalog = ClaimCatalog::Reading;
                ClaimStart::CatalogRead
            }
            ClaimCatalog::Reading => ClaimStart::Nothing,
            ClaimCatalog::Read(holders) => match holders.get(&key.fingerprint()) {
                None => return ClaimAdmission::Begin(input),
                Some(holder) => {
                    let holder = *holder;
                    self.claiming.insert(key.clone(), holder);
                    ClaimStart::Claim { holder }
                }
            },
        };
        self.park(key, input);
        ClaimAdmission::Parked { start }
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
    /// key its catalog names or that may still owe a holder a forget, and again after a failed
    /// read. Returns whether a read is to start.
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

    /// Begins reading the catalog again after a failed read, when input still waits for it.
    /// Returns whether a read is to start.
    pub(super) fn restart_catalog_read(&mut self) -> bool {
        if let ClaimCatalog::Unread = self.catalog
            && !self.parked.is_empty()
        {
            self.catalog = ClaimCatalog::Reading;
            return true;
        }
        false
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

/// A claim step that failed and is tried again once its time comes.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum RetryStep {
    Locate {
        key: BranchKey,
    },
    /// Read the catalog again for the input still parked.
    CatalogRead,
    /// Claim `key` from `holder` again.
    Claim {
        key: BranchKey,
        holder: Unit,
    },
    /// Ask the holder of `page` again to forget its keys, which this unit installed.
    Forget {
        page: ForgetPage,
    },
}

/// The failed claim steps of one claimant unit, each tried again after the runtime's reconnect
/// backoff, which grows with each failure and so bounds how often a unit asks an owner that does
/// not answer.
pub(super) struct ClaimRetries {
    pending: Vec<PendingRetry>,
    backoff: RuntimeReconnectBackoff,
}

/// One failed step and when it is tried again.
struct PendingRetry {
    at: Instant,
    step: RetryStep,
}

impl ClaimRetries {
    pub(super) fn new() -> Self {
        Self {
            pending: Vec::new(),
            backoff: RuntimeReconnectBackoff::default(),
        }
    }

    /// Tries `step` again after the next backoff delay.
    pub(super) fn later(&mut self, step: RetryStep) {
        let at = Instant::now() + self.backoff.take_next_delay();
        self.pending.push(PendingRetry { at, step });
    }

    /// When the next step is due, while one waits.
    pub(super) fn next_due(&self) -> Option<Instant> {
        let mut next = None::<Instant>;
        for retry in &self.pending {
            next = match next {
                Some(at) if at <= retry.at => Some(at),
                _ => Some(retry.at),
            };
        }
        next
    }

    /// Takes every step whose time came by `now`, in the order they failed.
    pub(super) fn take_due(&mut self, now: Instant) -> Vec<RetryStep> {
        let mut due = Vec::new();
        let mut waiting = Vec::new();
        for retry in std::mem::take(&mut self.pending) {
            if retry.at <= now {
                due.push(retry.step);
            } else {
                waiting.push(retry);
            }
        }
        self.pending = waiting;
        due
    }
}

/// Every way moving one key between units fails. Each leaves the key's state in its holder, so the
/// claimant tries again.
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
    #[error("the released state of {branch} could not be fetched from its holder")]
    Fetch { branch: BranchScope },
    #[error("the released state of {branch} could not be installed under this unit")]
    Install { branch: BranchScope },
    #[error("the branch of a released key could not be restored here ({branch})")]
    Restore { branch: BranchScope },
    #[error("the released row of {branch} is not a row of the relay's schema")]
    ReleasedRow { branch: BranchScope },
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

    /// Sends `request` to the owner of `unit` of `entity`, answering it here when this node owns
    /// the unit.
    ///
    /// A parametrizer's partition can ask for a placement, which holds a shared stream until the
    /// partition answers it. The holder of a processor's or relay's key can need a shared stream to
    /// report activity before it answers. So the two travel on streams of their own: were they to
    /// share them, a partition could wait for a stream that only its own answer frees.
    async fn send_partition_request(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        unit: Unit,
        request: PartitionTransitionRequest,
    ) -> error_stack::Result<PartitionTransitionAnswer, PartitionClaimError> {
        let owner = self.partition_unit_owner(domain, entity, unit)?;
        let dispatcher = self.inner.remote_dispatcher.load_full().ok_or_else(|| {
            Report::new(PartitionClaimError::Request {
                entity: entity.clone(),
                unit,
            })
        })?;
        let answer = if &owner == dispatcher.local_node_id() {
            self.answer_partition_transition(request).await
        } else {
            let answered = if entity.kind == ModelKind::Parametrizer {
                dispatcher
                    .request(&owner, BranchClaimRequest(request))
                    .await
            } else {
                dispatcher.request(&owner, StateClaimRequest(request)).await
            };
            answered
                .change_context_lazy(|| PartitionClaimError::Request {
                    entity: entity.clone(),
                    unit,
                })?
                .result
        };
        answer.map_err(|failure| {
            Report::new(PartitionClaimError::Refused {
                entity: entity.clone(),
                unit,
                failure,
            })
        })
    }

    /// Asks the holder `subject` names to release `key`.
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
    ) -> error_stack::Result<PartitionClaimOutcome, PartitionClaimError> {
        let request = PartitionTransitionRequest::Release {
            subject: subject.clone(),
            key: BranchKey::to_remote_key(&Some(key.clone())),
        };
        let answer = self
            .send_partition_request(&subject.domain, &subject.entity, subject.holder, request)
            .await?;
        match answer {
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

    /// Asks the holder `subject` names to forget the keys of `page`, and returns once the holder's
    /// node has stored that the unit gave all of them away.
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
    ) -> error_stack::Result<(), PartitionClaimError> {
        let request = PartitionTransitionRequest::Forget {
            subject: subject.clone(),
            keys: page.keys.clone(),
        };
        let answer = self
            .send_partition_request(&subject.domain, &subject.entity, page.holder, request)
            .await?;
        match answer {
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
            match self
                .send_partition_request(domain, entity, peer, request)
                .await?
            {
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
            self.request_partition_forget(&subject, &ForgetPage::of(key, copy.unit))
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
                let answer = self
                    .send_partition_request(domain, entity, peer, request)
                    .await?;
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

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_interconnect::PartitionTransitionResponse;
    use nervix_models::{FieldName, ModelName};

    use super::*;
    use crate::{
        runtime::{
            parametrizer_partition::follower_tests::OwnerAndFollower,
            test_fixtures::{domain, named},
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
                .request_partition_release(&subject, &tenant("acme"))
                .await
                .expect("the node that owns the unit answers this kind of claim");
            assert_eq!(outcome, PartitionClaimOutcome::NotHeld);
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
        assert_eq!(claimant.claim_holder(&beta), Some(Unit::partition(1)));
        assert_eq!(claimant.claim_settled(&beta), VecDeque::from([1, 2]));
        assert_eq!(claimant.claiming(), 0);
        assert_eq!(claimant.claim_holder(&beta), None);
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

    #[test]
    fn a_failed_catalog_read_can_start_again_without_waiting_input() {
        let mut claimant = PartitionClaimant::<u64>::new(4);
        assert!(claimant.start_catalog_read());
        assert!(claimant.catalog_failed());
        assert!(claimant.start_catalog_read());
    }

    #[test]
    fn only_a_unit_the_current_count_schedules_is_a_current_unit() {
        let partitions = |count: u16| {
            nervix_models::ResolvedParametrizerPartitions::Direct(
                std::num::NonZeroU16::new(count).assured("the test counts are positive"),
            )
        };
        let shrinking = |unit| UnitPartitionTransition {
            parametrizer: ParametrizerName::parse("by_tenant")
                .assured("the test parametrizer name is valid"),
            epoch: PartitionEpochNumber::FIRST.next(),
            current: RelayPartitioning::of_partitions(partitions(4)),
            previous: RelayPartitioning::of_partitions(partitions(8)),
            unit,
        };
        assert!(shrinking(Unit::partition(3)).is_current_unit());
        assert!(!shrinking(Unit::partition(5)).is_current_unit());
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
}
