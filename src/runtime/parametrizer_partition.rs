//! The scheduled owner of one parametrizer partition and the table its followers read.
//!
//! Layer: data plane.
//! - **Owns.** One registry's lifetime, its immutable table and one view per cluster node.
//! - **Depends on.** Scheduled partition identity, pure admission decisions and typed reports.
//! - **Must not know.** Plexus text, message payloads or another partition's registry.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "owns the branch lifetime of one scheduled partition"
    )
)]

use std::{collections::BTreeSet, num::NonZeroUsize};

mod follow;
#[cfg(test)]
pub(super) mod follower_tests;
mod followers;
mod install;
mod lifecycle_offers;
mod maintenance;
#[cfg(test)]
mod named_branch_tests;
mod parts;
#[cfg(test)]
mod paused_takeover_tests;
mod publication;
mod relay_parts;
mod requests;
mod service_restore;
#[cfg(test)]
mod service_restore_tests;
#[cfg(any(test, feature = "benchmarks"))]
mod test_partition;
mod transition;
#[cfg(all(test, feature = "shuttle"))]
mod transition_shuttle_tests;
#[cfg(test)]
mod transition_tests;
mod wasm_records;

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
pub(super) use follow::FollowedPartition;
use imbl::{GenericHashMap, GenericOrdMap, ordmap::DiffItem, shared_ptr::DefaultSharedPtr};
use meticulous::OptionExt as _;
use nervix_interconnect::{
    BranchActivitySource, BranchDecisionChange, BranchDecisionKind, BranchExchangeRefusal,
    BranchOwnershipAnswer, BranchOwnershipRequest, BranchOwnershipResponse, BranchPartitionSubject,
    BranchPlaceMode, BranchPublicationRequest, BranchTableEntryWire, BranchTablePageRequest,
    BranchTablePublication, HeldBranchTable, PartitionClaimOutcome, PartitionClaimSubject,
    PartitionTransitionAnswer, PoolClass, ReleasedBranch, ReleasedKey, RemoteOperationFailure,
    RemoteOperationSubject, RuntimeStateKind,
};
use nervix_models::{
    BranchWasmStates, ClusterNodeName, CommandExecutionReference, DomainName, DomainNodeRef,
    DomainNodeUnitRef, HolderStart, ModelKind, ModelName, NodeRef, ParametrizerName,
    PartitionEpochNumber, Timestamp, Unit, WasmSavedStateRejection, WasmStateGeneration,
    WasmStateRecoveryAdmission, WasmStateRecoveryOutcome, WasmStateResetScope, parse_duration_text,
};
use nervix_primitives::{
    publication::ArcSwap,
    sync::{
        Arc, Mutex, MutexGuard, StdArc,
        atomic::{AtomicBool, Ordering},
        blocking, watch,
    },
    task::AbortOnDropHandle,
    time::Instant,
};
use nervix_recovery::Reported as _;
pub(super) use parts::{BranchParts, BranchStanding, NodePart};
pub(super) use relay_parts::Superseded;
#[cfg(test)]
pub(super) use test_partition::{TestBranchPartition, test_table_view};

use self::{followers::PartitionFollowers, transition::OwnerTransition};
use super::{
    BranchKey, BranchRegistry, BranchSnapshotEntry, CheckpointLineageHandle, NodeSave,
    PersistedRuntimeStateEntry, RelayPartitioning, Runtime,
    branch_lru_state::{BranchLruSnapshotError, encode_branch_lru_snapshot},
    partition_claims::{ForgetPage, PartitionClaimError, UnitPartitionTransition},
    partition_holdings::HoldingsTracker,
};
use crate::{
    metrics::BranchEvictionReason,
    registry::{
        BranchLifetimeDecision, BranchLifetimeIntent, BranchPlacementDecision, ExecutionRevision,
        decide_branch_lifetime, decide_branch_placement,
    },
};

type BranchMap = GenericHashMap<BranchKey, BranchTableEntry, ahash::RandomState, DefaultSharedPtr>;
type BranchViewMap = GenericOrdMap<ViewKey, BranchViewEntry, DefaultSharedPtr>;

/// What the partition that takes a key over asks of the one that holds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PartitionClaimStep {
    /// Drain the key's branch and describe its lifetime, which the holder keeps until the forget.
    Release,
    /// Drop the key, whose lifetime the claimant has stored.
    Forget,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct BranchTableEntry {
    pub(super) incarnation: u64,
    pub(super) draining: bool,
    /// The partition this owner took the branch over from, until that partition confirms it forgot
    /// the branch. The branch stays here at least until then. Only an owner in a partition
    /// transition reads it.
    pending_forget: Option<Unit>,
    /// What the lifetime records about the guest state of each WASM processor the partition
    /// divides: its own generation and its recovery budget.
    pub(super) wasm: BranchWasmStates,
}

/// The owner's immutable publication. Only the owner constructs its next value.
#[derive(Clone, Default)]
pub(super) struct BranchTable {
    pub(super) branches: BranchMap,
    pub(super) version: u64,
}

impl BranchTable {
    /// Whether a claimant took the branch of `key` over, so that it only waits to be forgotten.
    fn is_draining(&self, key: &BranchKey) -> bool {
        self.branches.get(key).is_some_and(|entry| entry.draining)
    }

    /// Whether the partition the branch of `key` was taken over from has yet to forget it.
    fn awaits_forget(&self, key: &BranchKey) -> bool {
        self.branches
            .get(key)
            .is_some_and(|entry| entry.pending_forget.is_some())
    }
}

/// A branch key in one partition's view, ordered by its fingerprint and then its canonical text.
/// Every key of one view has its parametrizer's key schema, whose field types are fixed, so the
/// canonical text identifies the typed key and this order agrees with key equality.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ViewKey(BranchKey);

impl ViewKey {
    pub(super) fn key(&self) -> &BranchKey {
        &self.0
    }
}

impl Ord for ViewKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.identity_order(&other.0)
    }
}

impl PartialOrd for ViewKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// One branch in this node's view: the owner's decision, and the parts this node runs for it.
#[derive(Clone, Debug)]
pub(super) struct BranchViewEntry {
    /// The owner's decision. It is absent once the owner removed the branch while a unit on this
    /// node still holds a part of it, which the unit stops, or keeps for the claimant of a key
    /// that moved to another partition; the entry leaves the view with its last part.
    decision: Option<BranchTableEntry>,
    parts: BranchParts,
}

impl BranchViewEntry {
    pub(super) fn decision(&self) -> Option<&BranchTableEntry> {
        self.decision.as_ref()
    }

    pub(super) fn parts(&self) -> &BranchParts {
        &self.parts
    }
}

impl PartialEq for BranchViewEntry {
    fn eq(&self, other: &Self) -> bool {
        self.decision == other.decision && self.parts.same(&other.parts)
    }
}

/// The one view this cluster node keeps of a partition's published table. It has no eviction
/// method and receives only the owner's typed decisions or its complete resynchronization. Each of
/// its branches holds the parts this node runs for it.
#[derive(Clone, Default)]
pub(super) struct BranchTableView {
    pub(super) branches: BranchViewMap,
    pub(super) version: u64,
    owner: Option<ClusterNodeName>,
}

impl BranchTableView {
    pub(super) fn entry(&self, key: &BranchKey) -> Option<&BranchTableEntry> {
        self.branches.get(&ViewKey(key.clone()))?.decision.as_ref()
    }

    /// The key of `key`'s branch as the owner's decision lists it, which also knows what external
    /// partition an inherited key came from. Nothing when the table does not hold the branch.
    pub(super) fn listed_key(&self, key: &BranchKey) -> Option<&BranchKey> {
        let (listed, entry) = self.branches.get_key_value(&ViewKey(key.clone()))?;
        entry.decision.as_ref()?;
        Some(listed.key())
    }

    /// Every branch the owner holds, draining or not, with its decision. A removed branch whose
    /// parts are still stopping on this node no longer exists, so it is not among them.
    pub(super) fn decided(&self) -> impl Iterator<Item = (&BranchKey, &BranchTableEntry)> {
        self.branches
            .iter()
            .filter_map(|(key, entry)| Some((key.key(), entry.decision.as_ref()?)))
    }

    /// The branch's parts on this node, also while a removed branch's parts are still stopping.
    pub(super) fn parts(&self, key: &BranchKey) -> Option<BranchParts> {
        Some(self.branches.get(&ViewKey(key.clone()))?.parts.clone())
    }

    /// Record `decision` for `key`, keeping the parts of the same incarnation and linking those of
    /// an earlier one that this node still holds.
    fn decide(&mut self, key: BranchKey, decision: BranchTableEntry) {
        let key = ViewKey(key);
        let parts = match self.branches.get(&key) {
            Some(existing) if existing.parts.incarnation() == decision.incarnation => {
                existing.parts.clone()
            }
            Some(existing) => BranchParts::new(decision.incarnation, Some(&existing.parts)),
            None => BranchParts::new(decision.incarnation, None),
        };
        self.branches.insert(
            key,
            BranchViewEntry {
                decision: Some(decision),
                parts,
            },
        );
    }

    /// Remove `key`'s decision. Its entry stays, without a decision, while this node still holds
    /// a part of it.
    fn remove_decision(&mut self, key: &ViewKey) {
        let Some(entry) = self.branches.get_mut(key) else {
            return;
        };
        if entry.parts.is_empty() {
            self.branches.remove(key);
        } else {
            entry.decision = None;
        }
    }

    /// This view after `publication`, or nothing when the change does not lead on from this view.
    /// A view at another revision than the one the change follows either missed a change before it
    /// or already has it.
    pub(super) fn apply(&self, publication: &BranchTablePublication) -> Option<Self> {
        if publication.follows != self.version {
            return None;
        }
        let mut next = self.clone();
        for change in &publication.changes {
            let key = BranchKey::from_remote_key(change.key.clone())
                .ok()
                .flatten()?;
            let view_key = ViewKey(key.clone());
            match change.kind {
                BranchDecisionKind::Create | BranchDecisionKind::Keep => {
                    if change.kind == BranchDecisionKind::Keep
                        && next.branches.get(&view_key)?.decision.as_ref()?.incarnation
                            != change.incarnation
                    {
                        return None;
                    }
                    next.decide(
                        key,
                        BranchTableEntry {
                            incarnation: change.incarnation,
                            draining: false,
                            pending_forget: None,
                            wasm: change.wasm.clone(),
                        },
                    );
                }
                BranchDecisionKind::Drain => {
                    let entry = next.branches.get_mut(&view_key)?.decision.as_mut()?;
                    if entry.incarnation != change.incarnation {
                        return None;
                    }
                    entry.draining = true;
                }
                BranchDecisionKind::Record => {
                    let entry = next.branches.get_mut(&view_key)?.decision.as_mut()?;
                    if entry.incarnation != change.incarnation {
                        return None;
                    }
                    entry.wasm = change.wasm.clone();
                }
                BranchDecisionKind::Remove => {
                    if next
                        .branches
                        .get(&view_key)
                        .and_then(|entry| entry.decision.as_ref())
                        .is_some_and(|entry| entry.incarnation == change.incarnation)
                    {
                        next.remove_decision(&view_key);
                    }
                }
            }
        }
        next.version = publication.version;
        Some(next)
    }

    pub(super) fn replace_from_wire(
        owner: ClusterNodeName,
        version: u64,
        entries: Vec<BranchTableEntryWire>,
    ) -> Option<Self> {
        let mut next = Self::default();
        for entry in entries {
            let key = BranchKey::from_remote_key(entry.key).ok().flatten()?;
            next.decide(
                key,
                BranchTableEntry {
                    incarnation: entry.incarnation,
                    draining: entry.draining,
                    pending_forget: None,
                    wasm: entry.wasm.clone(),
                },
            );
        }
        next.version = version;
        next.owner = Some(owner);
        Some(next)
    }

    /// The owner's complete table as this node's view, with no part yet.
    fn of_table(owner: ClusterNodeName, table: &BranchTable) -> Self {
        let mut next = Self::default();
        for (key, entry) in table.branches.iter() {
            next.decide(
                key.clone(),
                BranchTableEntry {
                    incarnation: entry.incarnation,
                    draining: entry.draining,
                    pending_forget: None,
                    wasm: entry.wasm.clone(),
                },
            );
        }
        next.version = table.version;
        next.owner = Some(owner);
        next
    }

    /// This complete table, holding the parts `previous` held: a branch of the same incarnation
    /// keeps its container, a new incarnation links the earlier one's parts, and a branch this
    /// table no longer names stays, without a decision, while a part of it remains.
    fn adopting_parts(mut self, previous: &BranchTableView) -> Self {
        for (key, entry) in previous.branches.iter() {
            self.adopt_parts(key, entry);
        }
        self
    }

    /// Take over the parts `entry` holds for `key`.
    fn adopt_parts(&mut self, key: &ViewKey, entry: &BranchViewEntry) {
        match self.branches.get_mut(key) {
            Some(next) if next.parts.incarnation() == entry.parts.incarnation() => {
                next.parts = entry.parts.clone();
            }
            Some(next) => {
                if !entry.parts.is_empty() {
                    next.parts = BranchParts::new(next.parts.incarnation(), Some(&entry.parts));
                }
            }
            None => {
                if !entry.parts.is_empty() {
                    self.branches.insert(
                        key.clone(),
                        BranchViewEntry {
                            decision: None,
                            parts: entry.parts.clone(),
                        },
                    );
                }
            }
        }
    }

    /// This view, with the parts `previous` holds and this one does not reach: `previous` gained
    /// them after one of the two was made from the other. A container this view made for the same
    /// lifetime has held no part yet, so it gives way.
    fn adopting_late_parts(&self, previous: &BranchTableView) -> Self {
        let mut next = self.clone();
        for (key, entry) in previous.branches.iter() {
            if entry.parts.is_empty() {
                continue;
            }
            let reached = self
                .branches
                .get(key)
                .and_then(|own| own.parts.lifetime(entry.parts.incarnation()))
                .is_some_and(|own| own.same(&entry.parts));
            if !reached {
                next.adopt_parts(key, entry);
            }
        }
        next
    }

    /// This view without `key`, for a follower that visits the key again in its next pass.
    pub(super) fn without(&self, key: &BranchKey) -> Self {
        let mut next = self.clone();
        next.branches.remove(&ViewKey(key.clone()));
        next
    }

    /// This view without `key`'s entry once the owner removed it and its last part left.
    fn without_released(&self, key: &BranchKey) -> Option<Self> {
        let key = ViewKey(key.clone());
        let entry = self.branches.get(&key)?;
        if entry.decision.is_some() || !entry.parts.is_empty() {
            return None;
        }
        let mut next = self.clone();
        next.branches.remove(&key);
        Some(next)
    }
}

/// One change of a node's view: what it held before, and what it holds since.
struct ViewStep {
    previous: StdArc<BranchTableView>,
    next: StdArc<BranchTableView>,
}

impl ViewStep {
    fn changed_nothing(&self) -> bool {
        StdArc::ptr_eq(&self.previous, &self.next)
    }

    /// Count this step in `decisions`, the number of decisions that changed the view.
    fn count_in(&self, decisions: &mut u64) {
        if self.changed_nothing() {
            return;
        }
        *decisions = decisions
            .checked_add(1)
            .assured("a partition decides about its branches fewer than 2^64 times");
    }

    /// Tell the relay parts of every branch this step changed what the owner decided about it. An
    /// entry leaves the view only when it holds no part, so nobody is left to tell about it.
    fn tell_relay_parts(&self) {
        for change in self.previous.branches.diff(&self.next.branches) {
            let (removed, entry) = match change {
                DiffItem::Add(_, entry) => (false, entry),
                DiffItem::Update {
                    old: (_, old),
                    new: (_, entry),
                } => (old.decision.is_some() && entry.decision.is_none(), entry),
                DiffItem::Remove(..) => continue,
            };
            match &entry.decision {
                Some(decision) => {
                    entry.parts.follow(if decision.draining {
                        BranchStanding::Draining
                    } else {
                        BranchStanding::Held
                    });
                    entry.parts.end_earlier();
                }
                None if removed => {
                    entry.parts.follow(BranchStanding::Ended);
                    entry.parts.end_earlier();
                }
                // A unit holds a lifetime the owner has not decided about.
                None => {}
            }
        }
    }

    /// Tell the relay parts of every branch the owner's complete table does not name that it
    /// ended. A lifetime that a unit here claims meanwhile is told again by its decision, which
    /// reaches this node before any of the branch's batches do.
    fn tell_unnamed_relay_parts(&self) {
        if self.changed_nothing() {
            return;
        }
        for (_, entry) in self.next.branches.iter() {
            if entry.decision.is_none() {
                entry.parts.follow(BranchStanding::Ended);
                entry.parts.end_earlier();
            }
        }
    }
}

/// The only mutable branch registry for one scheduled partition. Its value is unit because the
/// branch's actual runtime parts remain with their follower units until the later migration tasks.
pub(super) struct ParametrizerPartition {
    pub(super) registry: BranchRegistry<BranchKey, BranchWasmStates>,
    pub(super) table: BranchTable,
    pub(super) subject: BranchPartitionSubject,
    pub(super) limit: NonZeroUsize,
    pub(super) ttl: std::time::Duration,
    followers: PartitionFollowers,
    /// The history this owner forms its registry in. It is the owner's own, because the owner of an
    /// earlier partition epoch goes on here even after this node took the unit over anew.
    checkpoint_lineage: CheckpointLineageHandle,
    pub(super) last_persisted_lsm: u64,
    /// What became of the last save of this owner's registry.
    last_save: RegistrySave,
    /// A changed share, a restored registry or a branch that could not leave yet needs one capacity
    /// pass before its next publication.
    pub(super) limit_needs_trim: bool,
    /// This owner's part in its parametrizer's partition transition, until the transition retires.
    transition: Option<OwnerTransition>,
}

/// What became of a save of a partition's registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use = "what a superseded registry holds is not stored"]
enum RegistrySave {
    /// The store holds the registry as it stands, or a later one of the same owner.
    Stored,
    /// The store keeps the registry of a later owner. This one still tells the nodes that follow it
    /// what it decides, but no other partition may rely on what it took over, released or forgot.
    Superseded,
}

pub(super) struct PlacedBranch {
    pub(super) incarnation: u64,
    pub(super) publication: Option<BranchTablePublication>,
}

/// The branch of a moved key, released by the partition that held it outside its place.
struct ReleasedFromPartition {
    holder: Unit,
    branch: ReleasedBranch,
}

/// What the partition a key was taken over from did about forgetting it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FormerPartitionForget {
    /// It forgot the key.
    Confirmed,
    /// It keeps the key for now and was not asked: this node's capture holds the domain.
    Withheld,
}

impl ParametrizerPartition {
    fn refresh_activity(&mut self, key: &BranchKey, at: Timestamp) {
        if self
            .registry
            .last_activity_of(key)
            .is_some_and(|last| last > at)
        {
            // A delayed report describes work that preceded the activity already recorded.
            // It must not make an old branch the most recent one.
            return;
        }
        // Arrival order determines LRU even when an unpaced domain gives several records the
        // same timestamp.
        self.registry.touch(key, at);
    }

    /// Whether this partition holds `key` for the partition its transition moves the key to.
    fn holds_outside_place(&self, key: &BranchKey) -> bool {
        self.transition
            .as_ref()
            .is_some_and(|transition| transition.holds_outside_place(key))
    }

    fn refresh_holdings(&mut self) {
        if let Some(transition) = self.transition.as_mut() {
            transition.withdraw_removed(&self.registry);
        }
    }

    /// Whether the partition this owner took the branch of `key` over from has yet to forget it. The
    /// branch's entry is all that remembers to ask, so the branch neither expires nor makes room for
    /// another one until then. Nothing has to be asked any more once the transition retired.
    fn owes_forget(&self, key: &BranchKey) -> bool {
        self.transition.is_some() && self.table.awaits_forget(key)
    }

    /// The branches that count towards the limit, the least recently active first.
    fn active_branches(&self) -> impl Iterator<Item = &BranchKey> {
        self.registry
            .branches()
            .map(|(key, _)| key)
            .filter(|key| !self.table.is_draining(key))
    }

    /// Evicts the branch of `key` to make room for another one. Where this owner still owes a forget
    /// for it, the branch stays, and the partition holds more than its share until a later trim finds
    /// the branch forgotten.
    fn evict(&mut self, key: &BranchKey) -> Option<BranchDecisionChange> {
        if self.owes_forget(key) {
            self.limit_needs_trim = true;
            return None;
        }
        let incarnation = self
            .registry
            .incarnation_of(key)
            .verified("the least recent branch came from this partition's registry");
        self.registry.remove(key);
        self.refresh_holdings();
        self.table.branches.remove(key);
        Some(BranchDecisionChange {
            key: BranchKey::to_remote_key(&Some(key.clone())),
            incarnation,
            kind: BranchDecisionKind::Remove,
            wasm: BranchWasmStates::none(),
        })
    }

    /// Whether a request takes this partition's turn before it places `key`, while the partition
    /// count changes. It has to claim the key, or to make room for it. Another request may be waiting
    /// for its turn to get the very branch that would leave, so both kinds are served in the order
    /// they came.
    fn placing_takes_turn(&self, key: &BranchKey) -> bool {
        if self.transition_to_claim(key).is_some() {
            return true;
        }
        self.transition.is_some()
            && !self.registry.contains_key(key)
            && self.registry.len() >= self.limit.get()
    }

    /// The transition under which another partition may hold `key`, so that this owner claims the
    /// key before it decides about it as new. Nothing for a key it already holds.
    fn transition_to_claim(&self, key: &BranchKey) -> Option<&UnitPartitionTransition> {
        let transition = &self.transition.as_ref()?.unit;
        if self.registry.contains_key(key) || !transition.may_lie_elsewhere(&Some(key.clone())) {
            return None;
        }
        Some(transition)
    }

    pub(super) fn new(
        subject: BranchPartitionSubject,
        limit: NonZeroUsize,
        ttl: std::time::Duration,
        followers: Vec<ClusterNodeName>,
        registry: BranchRegistry<BranchKey, BranchWasmStates>,
        checkpoint_lineage: CheckpointLineageHandle,
    ) -> Self {
        let mut table = BranchTable {
            version: registry.version(),
            ..BranchTable::default()
        };
        for entry in registry.snapshot_entries_with(BranchWasmStates::clone) {
            table.branches.insert(
                entry.key,
                BranchTableEntry {
                    incarnation: entry.incarnation,
                    draining: false,
                    pending_forget: None,
                    wasm: entry.wasm,
                },
            );
        }
        Self {
            registry,
            table,
            subject,
            limit,
            ttl,
            followers: PartitionFollowers::new(followers),
            checkpoint_lineage,
            last_persisted_lsm: 0,
            last_save: RegistrySave::Stored,
            limit_needs_trim: false,
            transition: None,
        }
    }

    /// The registry as it stands, as a checkpoint of the history this owner forms it in.
    fn registry_checkpoint(
        &self,
    ) -> error_stack::Result<PersistedRuntimeStateEntry, BranchOwnershipError> {
        let entries = self
            .registry
            .snapshot_entries_with(BranchWasmStates::clone)
            .into_iter()
            .map(|entry| BranchSnapshotEntry {
                key: Some(entry.key),
                last_ingestion: entry.last_ingestion,
                incarnation: entry.incarnation,
                wasm: entry.wasm,
            })
            .collect::<Vec<_>>();
        let payload =
            encode_branch_lru_snapshot(&entries).change_context(BranchOwnershipError::Encode)?;
        Ok(PersistedRuntimeStateEntry {
            lineage: self.checkpoint_lineage.current(),
            lsm: self.registry.version(),
            payload,
        })
    }

    /// Restore one lifetime directly into the partition owner's registry and published table.
    /// The checkpoint's revision is installed after its final entry.
    fn restore_entry(
        &mut self,
        key: BranchKey,
        last_ingestion: Timestamp,
        incarnation: u64,
        wasm: BranchWasmStates,
    ) {
        self.limit_needs_trim = true;
        self.registry
            .insert_restored(key.clone(), last_ingestion, incarnation, wasm.clone());
        self.table.branches.insert(
            key,
            BranchTableEntry {
                incarnation,
                draining: false,
                pending_forget: None,
                wasm: wasm.clone(),
            },
        );
    }

    /// Move the published table to the registry's revision, and describe that step to the nodes
    /// that follow the table.
    ///
    /// A step names the revision it follows, so whoever missed the step before it can tell. That
    /// takes a new revision for every step: two different tables at one revision would look like
    /// the same one.
    fn publish_changes(&mut self, changes: Vec<BranchDecisionChange>) -> BranchTablePublication {
        let version = self.registry.version();
        let follows = std::mem::replace(&mut self.table.version, version);
        assert!(
            follows < version,
            "every decision about a branch advances the registry's revision"
        );
        BranchTablePublication {
            subject: self.subject.clone(),
            follows,
            version,
            changes,
        }
    }

    /// Remove only this owner's least recently active branches when a new schedule lowers its
    /// share. A newly placed or claimed branch is protected until its answer is published. One this
    /// owner still owes a forget for leaves with a later trim, once its former partition forgot it.
    fn trim_to_limit(&mut self, protected: Option<&BranchKey>) -> Option<BranchTablePublication> {
        self.limit_needs_trim = false;
        let excess = self
            .active_branches()
            .count()
            .checked_sub(self.limit.get())?;
        if excess == 0 {
            return None;
        }
        let is_protected = |key: &BranchKey| protected.is_some_and(|protected| protected == key);
        let owing = self
            .active_branches()
            .filter(|key| !is_protected(key))
            .take(excess)
            .filter(|key| self.owes_forget(key))
            .count();
        self.limit_needs_trim = owing > 0;
        let leaving = excess
            .checked_sub(owing)
            .verified("only the branches that have to leave were searched for owed forgets");
        if leaving == 0 {
            return None;
        }
        let in_transition = self.transition.is_some();
        let table = &self.table;
        let removed = self.registry.evict_lru_matching(leaving, |key| {
            !table.is_draining(key)
                && !is_protected(key)
                && !(in_transition && table.awaits_forget(key))
        });
        assert_eq!(
            removed.len(),
            leaving,
            "a nonzero share leaves enough unprotected active branches to retire"
        );
        let changes = removed
            .into_iter()
            .map(|(key, _)| {
                let incarnation = self
                    .table
                    .branches
                    .remove(&key)
                    .verified("the retired branch has one published table entry")
                    .incarnation;
                BranchDecisionChange {
                    key: BranchKey::to_remote_key(&Some(key)),
                    incarnation,
                    kind: BranchDecisionKind::Remove,
                    wasm: BranchWasmStates::none(),
                }
            })
            .collect();
        self.refresh_holdings();
        Some(self.publish_changes(changes))
    }

    /// Join the removals a lowered share asks for to `publication`, as one step from the revision
    /// before both.
    fn append_limit_removals(
        &mut self,
        publication: Option<BranchTablePublication>,
        protected: Option<&BranchKey>,
    ) -> Option<BranchTablePublication> {
        let Some(trimmed) = self.trim_to_limit(protected) else {
            return publication;
        };
        match publication {
            Some(mut publication) => {
                publication.changes.extend(trimmed.changes);
                publication.version = trimmed.version;
                Some(publication)
            }
            None => Some(trimmed),
        }
    }

    /// Decide synchronously from this partition's registry, then publish removal and creation as
    /// one immutable revision. The entry point still holds the source record while the caller
    /// distributes that revision.
    pub(super) fn place(&mut self, key: BranchKey, accepted_at: Timestamp) -> PlacedBranch {
        if self.limit_needs_trim {
            let protected = key.clone();
            let mut placed = self.place_decided(key, accepted_at);
            placed.publication = self.append_limit_removals(placed.publication, Some(&protected));
            placed
        } else {
            self.place_decided(key, accepted_at)
        }
    }

    fn place_decided(&mut self, key: BranchKey, accepted_at: Timestamp) -> PlacedBranch {
        let present = self.registry.contains_key(&key);
        let origin_changed = present
            && self
                .registry
                .stored_key(&key)
                .is_some_and(|stored| stored.inherited_origin() != key.inherited_origin());
        if origin_changed {
            // An inherited key may arrive from a new external shard without changing its
            // branch identity. Its current origin must survive a checkpoint and handoff.
            self.registry.replace_key(key.clone());
        }
        if let Some(transition) = self.transition.as_mut() {
            transition.confirm(&key);
        }
        let decision =
            if present || (self.transition.is_none() && self.registry.len() < self.limit.get()) {
                // A present key is always kept. For a new key below the limit, the registry length
                // is an upper bound on active branches, including any branch already draining. In
                // either case no eviction candidate or full scan is needed.
                decide_branch_placement(present, self.registry.len(), self.limit, None)
            } else {
                decide_branch_placement(
                    present,
                    self.active_branches().count(),
                    self.limit,
                    self.active_branches().next(),
                )
            };
        match decision {
            BranchPlacementDecision::Keep => {
                self.refresh_activity(&key, accepted_at);
                let incarnation = self
                    .registry
                    .incarnation_of(&key)
                    .verified("the branch found by the decision remains in this registry");
                let publication = origin_changed.then(|| {
                    let entry = self
                        .table
                        .branches
                        .remove(&key)
                        .verified("the kept branch has one published table entry");
                    let wasm = entry.wasm.clone();
                    self.table.branches.insert(key.clone(), entry);
                    self.publish_changes(vec![BranchDecisionChange {
                        key: BranchKey::to_remote_key(&Some(key.clone())),
                        incarnation,
                        kind: BranchDecisionKind::Keep,
                        wasm,
                    }])
                });
                PlacedBranch {
                    incarnation,
                    publication,
                }
            }
            BranchPlacementDecision::Create { retire } => {
                let mut changes = Vec::new();
                if let Some(retired) = retire {
                    changes.extend(self.evict(&retired));
                }
                self.registry
                    .insert_changed(key.clone(), accepted_at, BranchWasmStates::none());
                let incarnation = self
                    .registry
                    .incarnation_of(&key)
                    .verified("the branch was inserted into this registry");
                self.table.branches.insert(
                    key.clone(),
                    BranchTableEntry {
                        incarnation,
                        draining: false,
                        pending_forget: None,
                        wasm: BranchWasmStates::none(),
                    },
                );
                changes.push(BranchDecisionChange {
                    key: BranchKey::to_remote_key(&Some(key)),
                    incarnation,
                    kind: BranchDecisionKind::Create,
                    wasm: BranchWasmStates::none(),
                });
                PlacedBranch {
                    incarnation,
                    publication: Some(self.publish_changes(changes)),
                }
            }
        }
    }

    /// Install the holder's exact lifetime before acknowledging its forget. A key still held
    /// outside its new place counts toward this holder's share until it moves or leaves.
    fn admit_claimed(
        &mut self,
        key: BranchKey,
        last_activity: Timestamp,
        incarnation: u64,
        holder: Unit,
    ) -> BranchTablePublication {
        let retire = if self.active_branches().count() >= self.limit.get() {
            self.active_branches().next().cloned()
        } else {
            None
        };
        let mut changes = Vec::new();
        if let Some(retired) = retire {
            changes.extend(self.evict(&retired));
        }
        self.registry.insert_restored(
            key.clone(),
            last_activity,
            incarnation,
            BranchWasmStates::none(),
        );
        self.registry.set_version(
            self.registry
                .version()
                .max(incarnation)
                .checked_add(1)
                .verified("a moved branch has room for its next registry revision"),
        );
        self.table.branches.insert(
            key.clone(),
            BranchTableEntry {
                incarnation,
                draining: false,
                pending_forget: Some(holder),
                // A claimed key keeps its lifetime, and its WASM guest state is placed under this
                // unit's generations, as a claim has always placed it, so it starts no record.
                wasm: BranchWasmStates::none(),
            },
        );
        if let Some(transition) = self.transition.as_mut() {
            transition.claimed_one();
        }
        changes.push(BranchDecisionChange {
            key: BranchKey::to_remote_key(&Some(key.clone())),
            incarnation,
            kind: BranchDecisionKind::Create,
            wasm: BranchWasmStates::none(),
        });
        let publication = self.publish_changes(changes);
        if self.limit_needs_trim {
            self.append_limit_removals(Some(publication), Some(&key))
                .verified("the claim always publishes its new branch")
        } else {
            publication
        }
    }

    /// A late report for a removed incarnation cannot refresh a new branch of the same key.
    /// An existing inherited key may move to another external shard without asking for a new
    /// place. Its input report carries the new origin into the owner's durable registry and view.
    pub(super) fn report(
        &mut self,
        key: &BranchKey,
        incarnation: u64,
        at: Timestamp,
    ) -> (bool, Option<BranchTablePublication>) {
        if self.table.is_draining(key) || self.registry.incarnation_of(key) != Some(incarnation) {
            return (false, None);
        }
        let origin_changed = self
            .registry
            .last_activity_of(key)
            .is_some_and(|last| last <= at)
            && self
                .registry
                .stored_key(key)
                .is_some_and(|stored| stored.inherited_origin() != key.inherited_origin());
        if origin_changed {
            self.registry.replace_key(key.clone());
            let entry = self
                .table
                .branches
                .remove(key)
                .verified("the reported branch has one published table entry");
            self.table.branches.insert(key.clone(), entry);
        }
        self.refresh_activity(key, at);
        if let Some(transition) = self.transition.as_mut() {
            // Existing keys use activity reports instead of Place.
            transition.confirm(key);
        }
        let publication = origin_changed.then(|| {
            let wasm = self
                .table
                .branches
                .get(key)
                .map(|entry| entry.wasm.clone())
                .verified("the reported branch has one published table entry");
            self.publish_changes(vec![BranchDecisionChange {
                key: BranchKey::to_remote_key(&Some(key.clone())),
                incarnation,
                kind: BranchDecisionKind::Keep,
                wasm,
            }])
        });
        (true, publication)
    }

    /// Gives the branch of `key` to the claimant that asks for it, and keeps it here, draining,
    /// until the claimant has it forgotten. A repeated release has the same answer.
    ///
    /// Only a branch held outside its place is given away, so an owner in no transition gives none.
    /// Input may have confirmed an inherited key here since the claimant found it. The branch is this
    /// partition's own by then, and the claimant hears what it would have heard had it looked later:
    /// nothing is held for it. So a draining branch always counts as one to move, and the transition
    /// waits until it is gone.
    fn release(
        &mut self,
        key: &BranchKey,
    ) -> (PartitionClaimOutcome, Option<BranchTablePublication>) {
        let Some(start) = self.transition.as_ref().map(OwnerTransition::start) else {
            return (PartitionClaimOutcome::NotHeld, None);
        };
        let Some(entry) = self
            .registry
            .snapshot_entries()
            .into_iter()
            .find(|entry| &entry.key == key)
        else {
            return (PartitionClaimOutcome::NotHeld, None);
        };
        let draining = self.table.is_draining(key);
        let decision = decide_branch_lifetime(
            true,
            draining,
            BranchLifetimeIntent::ReleaseForClaim {
                outside_place: self.holds_outside_place(key),
            },
        );
        if decision == BranchLifetimeDecision::Keep && !draining {
            return (PartitionClaimOutcome::NotHeld, None);
        }
        let outcome = PartitionClaimOutcome::Released {
            key: ReleasedKey::Branch(ReleasedBranch {
                incarnation: entry.incarnation,
                last_activity: entry.last_ingestion,
                checkpoints: Vec::new(),
            }),
            start,
        };
        if decision == BranchLifetimeDecision::Keep {
            return (outcome, None);
        }
        if let Some(table_entry) = self.table.branches.get_mut(key) {
            table_entry.draining = true;
        }
        if let Some(transition) = self.transition.as_mut() {
            transition.gave_one();
        }
        self.registry.set_version(
            self.registry
                .version()
                .checked_add(1)
                .verified("a released branch has room for its next registry revision"),
        );
        let publication = self.publish_changes(vec![BranchDecisionChange {
            key: BranchKey::to_remote_key(&Some(key.clone())),
            incarnation: entry.incarnation,
            kind: BranchDecisionKind::Drain,
            wasm: BranchWasmStates::none(),
        }]);
        (outcome, Some(publication))
    }

    fn forget(&mut self, key: &BranchKey) -> Option<BranchTablePublication> {
        let incarnation = self.registry.incarnation_of(key);
        if decide_branch_lifetime(
            incarnation.is_some(),
            self.table.is_draining(key),
            BranchLifetimeIntent::ForgetAfterClaim {
                outside_place: self.holds_outside_place(key),
            },
        ) != BranchLifetimeDecision::Remove
        {
            return None;
        }
        let incarnation = incarnation.verified("the removal decision found this branch");
        self.registry.remove(key);
        self.refresh_holdings();
        self.table.branches.remove(key);
        Some(self.publish_changes(vec![BranchDecisionChange {
            key: BranchKey::to_remote_key(&Some(key.clone())),
            incarnation,
            kind: BranchDecisionKind::Remove,
            wasm: BranchWasmStates::none(),
        }]))
    }

    /// What becomes of the branch of `key` once its TTL passed without activity. `held_keys_stay`
    /// says whether this scan passes over the branches held outside their place.
    fn decide_idle(&self, key: &BranchKey, held_keys_stay: bool) -> BranchLifetimeDecision {
        decide_branch_lifetime(
            self.registry.contains_key(key),
            self.table.is_draining(key),
            BranchLifetimeIntent::ExpireIdle {
                claim_depends: self.owes_forget(key)
                    || (held_keys_stay && self.holds_outside_place(key)),
            },
        )
    }

    /// Forget what every lifetime records about the guest state of a WASM processor `kept` does
    /// not name, as a processor that left the schedule ended every lifetime of its guest state. The
    /// owner's next resynchronization publishes the changed records.
    pub(super) fn forget_wasm_records_except(&mut self, kept: &BTreeSet<ModelName>) {
        let changed = self.registry.record_states(|state| {
            let mut next = BranchWasmStates::clone(state);
            if next.retain_processors(|processor| kept.contains(processor)) {
                return Some(next);
            }
            None
        });
        if !changed {
            return;
        }
        // The table publishes each held lifetime's record, so the same change keeps it equal.
        for (_, entry) in self.table.branches.iter_mut() {
            entry
                .wasm
                .retain_processors(|processor| kept.contains(processor));
        }
        // Every follower gets the complete table with the schedule that dropped the processor.
        self.table.version = self.registry.version();
    }

    /// Change what `key`'s lifetime `incarnation` records about WASM guest state through `change`,
    /// and publish the record when it changed. `None` when this partition no longer holds that
    /// lifetime, whose record ended with it.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies one change to the lifetime's WASM record")
    )]
    pub(super) fn change_wasm_record<R>(
        &mut self,
        key: &BranchKey,
        incarnation: u64,
        change: impl FnOnce(&mut BranchWasmStates) -> R,
    ) -> Option<(R, Option<BranchTablePublication>)> {
        if self.registry.incarnation_of(key) != Some(incarnation) {
            return None;
        }
        let current = self.registry.get(key)?;
        let mut next = BranchWasmStates::clone(&current);
        let result = change(&mut next);
        if next == *current {
            return Some((result, None));
        }
        self.registry.record_state(key, next.clone());
        let entry = self
            .table
            .branches
            .get_mut(key)
            .verified("a lifetime this registry holds has one published table entry");
        entry.wasm = next.clone();
        let publication = self.publish_changes(vec![BranchDecisionChange {
            key: BranchKey::to_remote_key(&Some(key.clone())),
            incarnation,
            kind: BranchDecisionKind::Record,
            wasm: next,
        }]);
        Some((result, Some(publication)))
    }

    /// Remove every branch whose TTL passed without activity, unless a claim still depends on it
    /// where it is. A key held outside its partition that nothing claims leaves too, and a claimant
    /// that comes later finds it gone and starts it afresh.
    pub(super) fn expire(&mut self, now: Timestamp) -> Option<BranchTablePublication> {
        let ttl = self.ttl;
        let held_keys_stay = self
            .transition
            .as_mut()
            .is_some_and(|transition| transition.begin_expiry_scan(now, ttl));
        let expired = self.registry.idle_keys(now, self.ttl, |key, _| {
            self.decide_idle(key, held_keys_stay) == BranchLifetimeDecision::Keep
        });
        if expired.is_empty() {
            return None;
        }
        let mut changes = Vec::with_capacity(expired.len());
        for key in expired {
            let incarnation = self
                .registry
                .incarnation_of(&key)
                .verified("the idle key came from this same registry");
            self.registry.remove(&key);
            self.table.branches.remove(&key);
            changes.push(BranchDecisionChange {
                key: BranchKey::to_remote_key(&Some(key)),
                incarnation,
                kind: BranchDecisionKind::Remove,
                wasm: BranchWasmStates::none(),
            });
        }
        self.refresh_holdings();
        Some(self.publish_changes(changes))
    }
}

/// A node's one view of a partition, and its owner state only when the schedule places the
/// partition here. Tokio's mutex admits place requests in their arrival order.
/// One WASM processor's guest state in one lifetime of one branch: what a request to the owner of
/// the branch's partition names when it records a generation or a recovery attempt there.
pub(crate) struct BranchWasmLifetime<'a> {
    pub(crate) domain: &'a DomainName,
    pub(crate) parametrizer: &'a ParametrizerName,
    pub(crate) key: &'a BranchKey,
    /// The branch's lifetime on its partition.
    pub(crate) incarnation: u64,
    pub(crate) processor: ModelName,
}

pub(super) struct ParametrizerPartitionService {
    pub(super) subject: BranchPartitionSubject,
    scheduled_owner: ClusterNodeName,
    partitioning: RelayPartitioning,
    generation: u64,
    /// This partition's turn to take keys over from other partitions: one place request, or one
    /// maintenance pass, at a time. Its holder waits for other partitions, and takes the owner only
    /// to read or change it. So the owner goes on answering, the claims of those same partitions
    /// included. A place request that needs the room of another branch takes the turn too, behind
    /// those that already wait for a key. Whoever copies the owner as a whole or replaces it takes
    /// the turn first, then the owner, and never meets a claim that is half done.
    claims: Mutex<()>,
    pub(super) owner: Mutex<Option<ParametrizerPartition>>,
    pub(super) view: ArcSwap<BranchTableView>,
    /// Held by whoever adds a branch's container or a relay's part to the view, or takes one out.
    /// An entry leaves the view because its container is empty, so nobody may put a part into that
    /// container meanwhile. It is held for one synchronous change of the view at a time.
    structure: blocking::Mutex<()>,
    /// Held while the view takes in one decision of the owner and the relay parts are told about
    /// it, so that the parts hear the decisions in the order the view took them in. It is taken
    /// before `structure`, which a part takes again as it leaves its branch. It guards how many
    /// decisions changed the view so far, by which a table that took a while to fetch finds out
    /// whether later news arrived in the meantime.
    deciding: blocking::Mutex<u64>,
    changed: watch::Sender<u64>,
    /// Set once a newer service of the same partition unit took this one's place on the node.
    /// Its followers then follow the newer one, whose view holds the same parts.
    superseded: AtomicBool,
    /// How many branches the published table has created, a claimed key's included. The owner's
    /// offers of its registry follow it.
    created: watch::Sender<u64>,
    maintenance: blocking::Mutex<Option<AbortOnDropHandle<()>>>,
}

impl ParametrizerPartitionService {
    /// A partition unit's service on this node. `replaced` is the service it takes the place
    /// of: the branches' parts on this node stay with the branches, so this one's view holds
    /// the containers the replaced one's view held from now on.
    pub(super) fn new(
        subject: BranchPartitionSubject,
        owner: Option<ParametrizerPartition>,
        scheduled_owner: ClusterNodeName,
        partitioning: RelayPartitioning,
        generation: u64,
        replaced: Option<&Self>,
    ) -> Arc<Self> {
        let inherited = replaced.map(|replaced| replaced.view.load_full());
        let view = match (&owner, inherited.as_deref()) {
            (Some(owner), Some(inherited)) => {
                BranchTableView::of_table(scheduled_owner.clone(), &owner.table)
                    .adopting_parts(inherited)
            }
            (Some(owner), None) => BranchTableView::of_table(scheduled_owner.clone(), &owner.table),
            // A follower has no authoritative table until the owner sends a full publication or
            // answers a query. Its starting view keeps the parts of the view it replaces, but
            // names no owner, so it authorizes neither a lookup nor removing retained state.
            (None, Some(inherited)) => BranchTableView {
                branches: inherited.branches.clone(),
                version: 0,
                owner: None,
            },
            (None, None) => BranchTableView::default(),
        };
        let version = view.version;
        Arc::new(Self {
            subject,
            scheduled_owner,
            partitioning,
            generation,
            claims: Mutex::new(()),
            owner: Mutex::new(owner),
            view: ArcSwap::from(StdArc::new(view)),
            structure: blocking::Mutex::new(()),
            deciding: blocking::Mutex::new(0),
            changed: watch::channel(version).0,
            superseded: AtomicBool::new(false),
            created: watch::channel(0).0,
            maintenance: blocking::Mutex::new(None),
        })
    }

    pub(super) fn changes(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    /// Mark this service as replaced by a newer one of the same partition unit, and wake its
    /// followers so that they follow the newer one.
    pub(super) fn supersede(&self) {
        self.superseded.store(true, Ordering::Release);
        self.announce_view();
    }

    pub(super) fn is_superseded(&self) -> bool {
        self.superseded.load(Ordering::Acquire)
    }

    /// The claim this partition makes of a key that the partition `holder` holds.
    fn claim_from(&self, holder: Unit) -> PartitionClaimSubject {
        PartitionClaimSubject {
            domain: self.subject.domain.clone(),
            entity: partition_key(&self.subject).entity.node,
            epoch: self.subject.epoch,
            holder,
            claimant: self.subject.unit,
        }
    }

    /// Take the change `publication` describes into this node's view. Returns whether the view took
    /// it. A view that holds no table of the scheduled owner, or holds it at another revision than
    /// the one the change follows, stays as it is.
    pub(super) fn publish(&self, publication: &BranchTablePublication) -> bool {
        if publication.subject != self.subject {
            return false;
        }
        let taken = std::cell::Cell::new(true);
        self.decide(|current| {
            // A change cannot repair the table of a previous owner, or stand in for a table that
            // has not arrived. The owner sends the complete table then.
            let next = if current.owner.as_ref() == Some(&self.scheduled_owner) {
                current.apply(publication)
            } else {
                None
            };
            match next {
                Some(next) => {
                    // RCU may retry after another publication wins its compare-and-swap. The
                    // notification must describe the final attempt, not an earlier failed one.
                    taken.set(true);
                    StdArc::new(next)
                }
                None => {
                    taken.set(false);
                    current.clone()
                }
            }
        });
        if !taken.get() {
            return false;
        }
        // Every decision changes the parts a follower holds: a creation instantiates them, a
        // drain or removal stops them. A follower compares the view it last followed with this
        // one, which visits only what changed, so admitting many keys stays linear.
        self.announce_view();
        self.count_created(
            publication
                .changes
                .iter()
                .filter(|change| change.kind == BranchDecisionKind::Create)
                .count(),
        );
        true
    }

    /// Wake whoever follows this node's view, to compare it with the one it followed last.
    fn announce_view(&self) {
        self.changed.send_replace(self.view.load().version);
    }

    /// Count `branches` more branches the published table created. A replica of the partition
    /// continues a branch only once the registry it holds names the branch, so the owner offers
    /// its registry as branches are created.
    fn count_created(&self, branches: usize) {
        if branches == 0 {
            return;
        }
        self.created.send_modify(|created| {
            *created = created
                .checked_add(branches.arch_into())
                .assured("a partition creates fewer than 2^64 branches");
        });
    }

    /// Take one decision of the owner into the view, and tell the relay parts of the branches it is
    /// about.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the owner's decisions and the parts that hear them share one order",
            key = "one partition unit's service on this node",
            bound = "one published decision at a time; the guard never crosses an await"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "one synchronous computation of the partition's next view")
    )]
    fn decide(&self, next: impl Fn(&StdArc<BranchTableView>) -> StdArc<BranchTableView>) {
        let mut decisions = self.deciding.lock();
        let step = self.change_view(next);
        step.count_in(&mut decisions);
        // The parts now belong to the newer service's view, whose own decisions they hear.
        if !self.is_superseded() {
            step.tell_relay_parts();
        }
    }

    /// Take the owner's complete table into the view, which also ends every branch it does not
    /// name.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the owner's decisions and the parts that hear them share one order",
            key = "one partition unit's service on this node",
            bound = "one published table at a time; the guard never crosses an await"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "one synchronous computation of the partition's next view")
    )]
    fn decide_all(&self, next: impl Fn(&StdArc<BranchTableView>) -> StdArc<BranchTableView>) {
        let mut decisions = self.deciding.lock();
        self.decide_all_while_locked(&mut decisions, next);
    }

    /// [`Self::decide_all`], for a caller that holds `deciding`.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "one synchronous computation of the partition's next view")
    )]
    fn decide_all_while_locked(
        &self,
        decisions: &mut u64,
        next: impl Fn(&StdArc<BranchTableView>) -> StdArc<BranchTableView>,
    ) {
        let step = self.change_view(next);
        step.count_in(decisions);
        if !self.is_superseded() {
            step.tell_relay_parts();
            step.tell_unnamed_relay_parts();
        }
    }

    /// How many decisions of the owner changed this view so far.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a table that is about to be fetched notes which decisions came before it",
            key = "one partition unit's service on this node",
            bound = "one read of a number; the guard never crosses an await"
        )
    )]
    fn decisions_taken(&self) -> u64 {
        *self.deciding.lock()
    }

    /// Take the complete table that was fetched since `decisions` decisions had changed this view,
    /// whatever revision the view holds. Returns whether the view took it: later news that arrived
    /// while the table was fetched stays.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the owner's decisions and the parts that hear them share one order",
            key = "one partition unit's service on this node",
            bound = "one fetched table at a time; the guard never crosses an await"
        )
    )]
    fn take_fetched_table(&self, table: &BranchTableView, decisions: u64) -> bool {
        let mut taken = self.deciding.lock();
        if *taken != decisions {
            return false;
        }
        self.decide_all_while_locked(&mut taken, |current| {
            StdArc::new(table.clone().adopting_parts(current))
        });
        true
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "an entry leaves the view only while no part can enter its container",
            key = "one partition unit's service on this node",
            bound = "one synchronous change of the view at a time; the guard never crosses an \
                     await"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "one synchronous computation of the partition's next view")
    )]
    fn change_view(
        &self,
        next: impl Fn(&StdArc<BranchTableView>) -> StdArc<BranchTableView>,
    ) -> ViewStep {
        let _structure = self.structure.lock();
        let previous = self.view.rcu(next);
        ViewStep {
            previous,
            next: self.view.load_full(),
        }
    }

    fn replace_view(&self, view: BranchTableView) {
        self.decide_all(|current| {
            if current.owner == view.owner && current.version > view.version {
                current.clone()
            } else {
                StdArc::new(view.clone().adopting_parts(current))
            }
        });
        self.announce_view();
    }

    /// Bring the view of the owner's own node to the owner's table after the view missed a change.
    /// The branches the view did not show until now count as created, as they do when their own
    /// change reaches it.
    fn replace_from_owner(&self, owner: &ParametrizerPartition) {
        let missed = self.view.load_full();
        let created = owner
            .table
            .branches
            .iter()
            .filter(|(key, entry)| {
                missed.entry(key).map(|held| held.incarnation) != Some(entry.incarnation)
            })
            .count();
        self.replace_view(BranchTableView::of_table(
            self.scheduled_owner.clone(),
            &owner.table,
        ));
        self.count_created(created);
    }

    /// Make this service the installed one of its partition unit, which `publish` does, in place of
    /// `replaced`. That is a new service, or the previous one coming back after a schedule failed
    /// to apply. It takes over the parts the other one's view gained since one of them was made
    /// from the other, and tells every relay part what its own table says about the branch. Nobody
    /// can bind to a part of either service meanwhile.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a committed schedule installs or replaces each partition unit's service once"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the installation's one synchronous publication of the service")
    )]
    fn begin(&self, replaced: Option<&Self>, publish: impl FnOnce()) {
        let _deciding = self.deciding.lock();
        self.superseded.store(false, Ordering::Release);
        let previous = match replaced {
            Some(replaced) => {
                // No decision of the replaced service is being told any more, and none is after
                // this.
                let _replaced_deciding = replaced.deciding.lock();
                let _replaced_structure = replaced.structure.lock();
                let _structure = self.structure.lock();
                let previous = replaced.view.load_full();
                self.view
                    .rcu(|current| StdArc::new(current.adopting_late_parts(&previous)));
                publish();
                replaced.supersede();
                previous
            }
            None => {
                publish();
                StdArc::new(BranchTableView::default())
            }
        };
        let step = ViewStep {
            previous,
            next: self.view.load_full(),
        };
        step.tell_relay_parts();
        if step.next.owner.is_some() {
            step.tell_unnamed_relay_parts();
        }
    }

    /// The container of `key`'s branch in the lifetime `incarnation`. One the view does not name
    /// joins it without a decision: a unit restores or claims a lifetime before the owner's table
    /// reaches this node, or keeps one whose key moved to another partition.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "an entry leaves the view only while no part can enter its container",
            key = "one partition unit's service on this node",
            bound = "one synchronous change of the view at a time; the guard never crosses an \
                     await"
        )
    )]
    pub(super) fn hold(&self, key: &BranchKey, incarnation: u64) -> BranchParts {
        let _structure = self.structure.lock();
        self.hold_while_locked(key, incarnation)
    }

    /// [`Self::hold`], for a caller that holds `structure`.
    fn hold_while_locked(&self, key: &BranchKey, incarnation: u64) -> BranchParts {
        let view_key = ViewKey(key.clone());
        let mut held = None;
        self.view.rcu(|current| {
            let existing = current.branches.get(&view_key);
            if let Some(parts) = existing.and_then(|entry| entry.parts.lifetime(incarnation)) {
                held = Some(parts);
                return current.clone();
            }
            // The owner's decision about another lifetime of the key stands: the held one is behind
            // it, where its unit finds it to stop it.
            if let Some(entry) = existing.filter(|entry| entry.decision.is_some()) {
                held = Some(entry.parts.link_earlier(incarnation));
                return current.clone();
            }
            let earlier = existing.map(|entry| &entry.parts);
            let parts = BranchParts::new(incarnation, earlier);
            held = Some(parts.clone());
            let mut next = BranchTableView::clone(current);
            next.branches.insert(
                view_key.clone(),
                BranchViewEntry {
                    decision: None,
                    parts,
                },
            );
            StdArc::new(next)
        });
        held.assured("every attempt of the update above records the container it publishes")
    }

    /// Let what is left of `key`'s earlier lifetimes go once their last parts have ended, and its
    /// entry leave this node's view once the owner removed it and its last part has stopped or been
    /// claimed.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "an entry leaves the view only while no part can enter its container",
            key = "one partition unit's service on this node",
            bound = "one synchronous change of the view at a time; the guard never crosses an \
                     await"
        )
    )]
    pub(super) fn release_removed(&self, key: &BranchKey) {
        let _structure = self.structure.lock();
        if let Some(parts) = self.view.load().parts(key) {
            parts.unlink_empty_earlier();
        }
        let released = std::cell::Cell::new(false);
        self.view
            .rcu(|current| match current.without_released(key) {
                Some(next) => {
                    released.set(true);
                    StdArc::new(next)
                }
                None => {
                    released.set(false);
                    current.clone()
                }
            });
        if released.get() {
            self.announce_view();
        }
    }
}

/// What a follower learns about one key's branch from the parametrizer partition's table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FollowedBranch {
    /// The table holds the branch in this incarnation, draining or not.
    Held(u64),
    /// The current owner's complete table does not hold the branch.
    Removed,
    /// Neither this node's view nor the partition's owner could answer.
    Unknown,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum BranchOwnershipError {
    #[error("the scheduled parametrizer partition is not available")]
    Unavailable,
    #[error("the key does not belong to the scheduled parametrizer partition")]
    WrongPartition,
    #[error("the parametrizer's declared limit does not fit this node")]
    InvalidLimit,
    #[error("the parametrizer's declared TTL is invalid")]
    InvalidTtl,
    #[error("the partition's lifecycle state cannot be placed")]
    StatePlacement,
    #[error("the partition's lifecycle state cannot be restored")]
    Restore,
    #[error("the partition's lifecycle state cannot be encoded")]
    Encode,
    #[error("the partition's lifecycle state cannot be persisted")]
    Persist,
    #[error("the partition owner cannot be reached")]
    Request,
    #[error("the partition owner refused the request: {0}")]
    Refused(RemoteOperationFailure),
    /// The owner's node is alive, and could not build the committed graphs. It answers for no
    /// partition until it loads its graphs, or the schedule names another owner.
    #[error("the partition owner runs no graph")]
    OwnerRunsNoGraph,
    #[error("the partition owner returned an unexpected answer")]
    UnexpectedAnswer,
    #[error("this node's table of the partition does not name the branch")]
    Unnamed,
}

impl From<BranchExchangeRefusal> for BranchOwnershipError {
    /// What the refusal of a partition's owner means to the node that asked it.
    fn from(refusal: BranchExchangeRefusal) -> Self {
        match refusal {
            BranchExchangeRefusal::RunsNoGraph => Self::OwnerRunsNoGraph,
            BranchExchangeRefusal::Operation(failure) => Self::Refused(failure),
        }
    }
}

fn partition_key(subject: &BranchPartitionSubject) -> DomainNodeUnitRef {
    DomainNodeUnitRef::new(
        DomainNodeRef::node_in(
            subject.domain.clone(),
            ModelKind::Parametrizer,
            ModelName::from(&subject.parametrizer),
        ),
        subject.unit,
    )
}

fn subject_failure(subject: &BranchPartitionSubject) -> RemoteOperationSubject {
    RemoteOperationSubject::entity(
        &subject.domain,
        ModelKind::Parametrizer,
        ModelName::from(&subject.parametrizer),
    )
}

impl Runtime {
    /// A failed follow request retries at the declared ownership handoff poll cadence, since a
    /// failed owner is replaced by that same schedule transition.
    pub(super) fn branch_follow_retry_interval(&self) -> std::time::Duration {
        self.cluster_parameters().ownership_handoff_poll_interval()
    }

    pub(super) fn next_branch_place_request(&self) -> u64 {
        self.inner
            .branch_place_sequence
            .fetch_add(1, nervix_primitives::sync::atomic::Ordering::Relaxed)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a backup checkpoints one selected parametrizer unit"
        )
    )]
    pub(super) async fn checkpoint_parametrizer_partition(
        &self,
        entity: &DomainNodeRef,
        unit: Unit,
    ) -> error_stack::Result<PersistedRuntimeStateEntry, BranchOwnershipError> {
        let key = DomainNodeUnitRef::new(entity.clone(), unit);
        let installed = self
            .inner
            .parametrizer_partitions
            .get(&key)
            .map(|service| service.value().clone());
        let Some(service) = installed else {
            return Err(Report::new(BranchOwnershipError::Unavailable));
        };
        let _claiming = service.claims.lock().await;
        let guard = service.owner.lock().await;
        let owner = guard
            .as_ref()
            .ok_or_else(|| Report::new(BranchOwnershipError::Unavailable))?;
        owner.registry_checkpoint()
    }

    /// The service of one partition unit installed on this node.
    pub(super) fn installed_branch_partition(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
    ) -> Option<Arc<ParametrizerPartitionService>> {
        let key = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                domain.clone(),
                ModelKind::Parametrizer,
                ModelName::from(parametrizer),
            ),
            unit,
        );
        nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one short lookup finds one installed partition's service and releases the map guard \
             before the service is read or waited on",
            self.inner.parametrizer_partitions.get(&key),
        )
        .map(|service| service.value().clone())
    }

    pub(super) fn branch_partition_changes(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
    ) -> Option<watch::Receiver<u64>> {
        self.installed_branch_partition(domain, parametrizer, unit)
            .map(|service| service.changes())
    }

    /// While a key moves to another partition, its former unit retains the old table entry until
    /// the owner drains or removes it. Followers keep their state for the partition claim while
    /// that entry exists. A missing service is unknown, so it cannot authorize state removal.
    /// During a repartition, an old processor unit keeps a key until its new unit has claimed
    /// the state. Read the already published views to distinguish that move from an eviction.
    /// An unknown view is conservative: it cannot authorize dropping the old state.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the committed partition count bounds one scan of immutable owner views"
        )
    )]
    fn branch_partition_views_hold_where(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
        holds: impl Fn(&BranchTableEntry) -> bool,
    ) -> Option<bool> {
        // A shrink keeps the previous count's extra units scheduled until their processor
        // state has moved. Their owner views still name live incarnations before a new
        // partition claims them; omitting those views would authorize an early removal.
        let units = transition
            .current
            .units()
            .into_iter()
            .chain(transition.previous.units())
            .collect::<BTreeSet<_>>();
        if units.is_empty() {
            return None;
        }
        let mut unknown = false;
        for unit in units {
            let subject = BranchPartitionSubject {
                domain: domain.clone(),
                parametrizer: parametrizer.clone(),
                unit,
                epoch: transition.epoch,
            };
            let Ok(service) = self.branch_partition_service(&subject) else {
                unknown = true;
                continue;
            };
            let Ok(owner) = self.branch_partition_owner(&subject) else {
                unknown = true;
                continue;
            };
            let view = service.view.load();
            if view.owner.as_ref() != Some(&owner) {
                unknown = true;
                continue;
            }
            if view.entry(key).is_some_and(&holds) {
                return Some(true);
            }
        }
        (!unknown).then_some(false)
    }

    /// Whether a published view of `parametrizer` under `transition` holds `key`'s branch in
    /// `incarnation`, read as [`Self::branch_partition_views_hold_where`] reads them.
    pub(super) fn branch_partition_views_hold_incarnation(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
        incarnation: u64,
    ) -> Option<bool> {
        self.branch_partition_views_hold_where(domain, parametrizer, transition, key, |entry| {
            entry.incarnation == incarnation
        })
    }

    /// Whether a published view of `parametrizer` under `transition` holds `key`'s branch in any
    /// incarnation, read as [`Self::branch_partition_views_hold_incarnation`] reads them. A
    /// materialized relay unit that holds a moved key's row deletes it only once no view does.
    pub(super) fn branch_partition_views_hold_key(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
    ) -> Option<bool> {
        self.branch_partition_views_hold_where(domain, parametrizer, transition, key, |_| true)
    }

    /// Read the node's one table view at the entry point where a key was computed. A present
    /// branch never enters the new-key request path.
    pub(super) fn entrypoint_branch_incarnation(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
    ) -> error_stack::Result<Option<u64>, BranchOwnershipError> {
        let subject = self.branch_partition_subject(domain, parametrizer, key)?;
        self.viewed_branch_incarnation(&subject, key)
    }

    /// The incarnation that a unit in `transition` finds for `key`, a key of its own partition, in
    /// that partition's table of the epoch the unit runs in.
    ///
    /// An activation starts the unit before it publishes the revision that entry points route by.
    /// Until then [`Self::entrypoint_branch_incarnation`] still answers from the previous epoch,
    /// where the key can belong to another partition.
    pub(super) fn transition_branch_incarnation(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
    ) -> error_stack::Result<Option<u64>, BranchOwnershipError> {
        let subject = BranchPartitionSubject {
            domain: domain.clone(),
            parametrizer: transition.parametrizer.clone(),
            unit: transition.unit,
            epoch: transition.epoch,
        };
        self.viewed_branch_incarnation(&subject, key)
    }

    /// The lifetime of `key`'s branch as this node's own table names it, for a task that is ending
    /// and waits for no owner any more.
    ///
    /// A teardown removes the domain's plan, which tells what partition holds a key, before it ends
    /// the domain's tasks. The partitions stay installed until those tasks have ended, so without
    /// the plan the layout they were installed with tells it.
    pub(super) fn named_branch_incarnation(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
    ) -> error_stack::Result<u64, BranchOwnershipError> {
        let subject = match self.branch_partition_subject(domain, parametrizer, key) {
            Ok(subject) => subject,
            Err(_) => self.installed_partition_subject(domain, parametrizer, key)?,
        };
        match self.viewed_branch_incarnation(&subject, key)? {
            Some(incarnation) => Ok(incarnation),
            None => Err(Report::new(BranchOwnershipError::Unnamed)),
        }
    }

    /// Whether this node can still ask an owner about `key`'s branch. Only the domain's plan tells
    /// whom to ask, and a teardown removes it before it ends the domain's tasks.
    pub(super) fn can_ask_partition_owner(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
    ) -> bool {
        self.branch_partition_subject(domain, parametrizer, key)
            .is_ok()
    }

    /// The incarnation this node's view of the partition `subject` holds for `key`, unless the
    /// branch drains there. A view that is not the scheduled owner's is unknown.
    fn viewed_branch_incarnation(
        &self,
        subject: &BranchPartitionSubject,
        key: &BranchKey,
    ) -> error_stack::Result<Option<u64>, BranchOwnershipError> {
        let service = self.branch_partition_service(subject)?;
        let owner = self.branch_partition_owner(subject)?;
        let view = service.view.load();
        if view.owner.as_ref() != Some(&owner) {
            return Err(Report::new(BranchOwnershipError::Unavailable));
        }
        Ok(match view.entry(key) {
            Some(entry) if !entry.draining => Some(entry.incarnation),
            _ => None,
        })
    }

    /// The incarnation this node's one table view holds for `key`, draining or not: a follower
    /// keeps a branch's part for as long as the branch exists, and a draining branch still does.
    /// A view that is not the scheduled owner's is unknown, so it can never authorize a removal.
    pub(super) fn followed_branch_incarnation(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
    ) -> error_stack::Result<Option<u64>, BranchOwnershipError> {
        let subject = self.branch_partition_subject(domain, parametrizer, key)?;
        let service = self.branch_partition_service(&subject)?;
        let owner = self.branch_partition_owner(&subject)?;
        let view = service.view.load();
        if view.owner.as_ref() != Some(&owner) {
            return Err(Report::new(BranchOwnershipError::Unavailable));
        }
        Ok(view.entry(key).map(|entry| entry.incarnation))
    }

    /// The service whose view decides, on this node, whether `key`'s branch of `parametrizer`
    /// exists: a wait for a row that only a visible branch reveals registers on its changes
    /// before it reads.
    pub(super) fn branch_partition_view(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
    ) -> Option<Arc<ParametrizerPartitionService>> {
        let subject = self
            .branch_partition_subject(domain, parametrizer, key)
            .ok()?;
        self.branch_partition_service(&subject).ok()
    }

    /// What the partition's table says about `key`'s branch for a follower about to keep state
    /// for it. A branch's first record can reach a follower before the owner's decision reaches
    /// this node's view, so a view without the key is read again from the partition's owner before
    /// the branch counts as removed.
    pub(super) async fn follow_branch(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
    ) -> FollowedBranch {
        if let Ok(Some(incarnation)) = self.followed_branch_incarnation(domain, parametrizer, key) {
            return FollowedBranch::Held(incarnation);
        }
        if self
            .refresh_branch_partition_view(domain, parametrizer, key)
            .await
            .is_err()
        {
            return FollowedBranch::Unknown;
        }
        match self.followed_branch_incarnation(domain, parametrizer, key) {
            Ok(Some(incarnation)) => FollowedBranch::Held(incarnation),
            Ok(None) => FollowedBranch::Removed,
            Err(_) => FollowedBranch::Unknown,
        }
    }

    /// Read the installed unit's one immutable branch view when a follower has only its unit and
    /// a branch fingerprint. A committed operation can recover a key from this view after its own
    /// local handle was lost; it must never infer a branch from that missing handle.
    pub(super) fn branch_partition_view_for_unit(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
    ) -> error_stack::Result<StdArc<BranchTableView>, BranchOwnershipError> {
        let service = self.installed_partition_service(domain, parametrizer, unit)?;
        let view = service.view.load_full();
        if view.owner.as_ref() != Some(&service.scheduled_owner) {
            return Err(Report::new(BranchOwnershipError::Unavailable));
        }
        Ok(view)
    }

    /// The service this node installed for one unit of `parametrizer`, whether or not the domain's
    /// plan is still on the node.
    fn installed_partition_service(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
    ) -> error_stack::Result<Arc<ParametrizerPartitionService>, BranchOwnershipError> {
        self.installed_branch_partition(domain, parametrizer, unit)
            .ok_or_else(|| Report::new(BranchOwnershipError::Unavailable))
    }

    /// The partition that holds `key` by the layout this node's installed partitions divide keys
    /// by.
    fn installed_partition_subject(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
    ) -> error_stack::Result<BranchPartitionSubject, BranchOwnershipError> {
        // Every partition of an installed epoch has its service here, whichever node owns it, so
        // the only partition or the first of several is always one of them.
        let installed = match self.installed_partition_service(domain, parametrizer, Unit::SINGLE) {
            Ok(service) => service,
            Err(_) => self.installed_partition_service(domain, parametrizer, Unit::partition(0))?,
        };
        let unit = installed
            .partitioning
            .unit_of(&Some(key.clone()))
            .change_context(BranchOwnershipError::WrongPartition)?;
        let mut subject = installed.subject.clone();
        subject.unit = unit;
        Ok(subject)
    }

    /// The schedule's exact owner and partition epoch for a computed branch key. Entry points
    /// call this only for a new key; processor and generator units never request a place.
    fn branch_partition_subject(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
    ) -> error_stack::Result<BranchPartitionSubject, BranchOwnershipError> {
        let execution = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one short schedule lookup resolves the computed key's current partition and releases \
             its guard before requesting a place",
            self.inner.executions.get(domain),
        )
        .ok_or_else(|| Report::new(BranchOwnershipError::Unavailable))?;
        let node = execution
            .revision
            .nodes
            .get(&NodeRef::new(
                ModelKind::Parametrizer,
                ModelName::from(parametrizer),
            ))
            .ok_or_else(|| Report::new(BranchOwnershipError::Unavailable))?;
        // During a stop, restart or failed installation the resolved node can lag the
        // committed partition epoch. The epoch carries the partition count that owns
        // this key and that the installed service was built for.
        let partitioning = match execution.revision.partition_epochs.get(parametrizer) {
            Some(epoch) => RelayPartitioning::of_partitions(epoch.partitions),
            None => RelayPartitioning::of(node.resolved_parametrization.as_ref()),
        };
        let unit = partitioning
            .unit_of(&Some(key.clone()))
            .change_context(BranchOwnershipError::WrongPartition)?;
        let epoch = match execution.revision.partition_epochs.get(parametrizer) {
            Some(epoch) => epoch.number,
            None => PartitionEpochNumber::FIRST,
        };
        Ok(BranchPartitionSubject {
            domain: domain.clone(),
            parametrizer: parametrizer.clone(),
            unit,
            epoch,
        })
    }

    fn branch_partition_service(
        &self,
        subject: &BranchPartitionSubject,
    ) -> error_stack::Result<Arc<ParametrizerPartitionService>, BranchOwnershipError> {
        if let Some(service) = self.installed_service_of_epoch(subject) {
            return Ok(service);
        }
        // During cluster preparation, the previous epoch remains live on peers whose old
        // entry points have not switched yet. Its owner and table remain authoritative for
        // those old requests until activation retires them together.
        if let Some(service) = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one short lookup reads the previous installed epoch while preparation is in flight",
            self.inner
                .previous_parametrizer_partitions
                .get(&(partition_key(subject), subject.epoch)),
        ) && service.subject == *subject
        {
            return Ok(service.value().clone());
        }
        // The rollback of a failed schedule puts the previous epoch's service back into its place,
        // which may have happened since the first look.
        self.installed_service_of_epoch(subject)
            .ok_or_else(|| Report::new(BranchOwnershipError::Unavailable))
    }

    /// This node's installed service of exactly the partition and epoch that `subject` names.
    fn installed_service_of_epoch(
        &self,
        subject: &BranchPartitionSubject,
    ) -> Option<Arc<ParametrizerPartitionService>> {
        let service = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one short lookup reads the installed service for this exact partition and releases \
             its guard before any owner request",
            self.inner
                .parametrizer_partitions
                .get(&partition_key(subject)),
        )?;
        if service.subject != *subject {
            return None;
        }
        Some(service.value().clone())
    }

    /// A follower can recover its view after it joins or misses a publication. This reads the
    /// owner; it never asks the owner to create a branch.
    pub(super) async fn refresh_branch_partition_view(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        let subject = self.branch_partition_subject(domain, parametrizer, key)?;
        let service = self.branch_partition_service(&subject)?;
        self.refresh_view_of(&service).await
    }

    /// [`Self::refresh_branch_partition_view`] for the installed partition `unit`, whatever keys
    /// it holds.
    pub(super) async fn refresh_unit_partition_view(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        let service = self.installed_partition_service(domain, parametrizer, unit)?;
        self.refresh_view_of(&service).await
    }

    async fn refresh_view_of(
        &self,
        service: &ParametrizerPartitionService,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        let owner = self.branch_partition_owner(&service.subject)?;
        let view = self
            .fetch_branch_partition_view(&service.subject, owner, None)
            .await?;
        service.replace_view(view);
        Ok(())
    }

    /// Read one immutable owner revision in bounded command replies. If the owner changes its
    /// table between pages, discard the partial result instead of installing a mixed revision.
    async fn fetch_branch_partition_view(
        &self,
        subject: &BranchPartitionSubject,
        owner: ClusterNodeName,
        expected_version: Option<u64>,
    ) -> error_stack::Result<BranchTableView, BranchOwnershipError> {
        let mut entries = Vec::new();
        let mut version = expected_version;
        let mut total = None;
        loop {
            let offset = u64::try_from(entries.len())
                .map_err(|_| Report::new(BranchOwnershipError::UnexpectedAnswer))?;
            let request = BranchTablePageRequest {
                subject: subject.clone(),
                version,
                offset,
            };
            let dispatcher = self
                .inner
                .remote_dispatcher
                .load_full()
                .ok_or_else(|| Report::new(BranchOwnershipError::Unavailable))?;
            let result = if dispatcher.local_node_id() == &owner {
                self.answer_branch_table_page(&request)
                    .map_err(BranchOwnershipError::Refused)
            } else {
                dispatcher
                    .request(&owner, request)
                    .await
                    .change_context(BranchOwnershipError::Request)?
                    .result
                    .map_err(BranchOwnershipError::from)
            };
            let answer = result.map_err(Report::new)?;
            if self.branch_partition_owner(subject)? != owner {
                return Err(Report::new(BranchOwnershipError::Unavailable));
            }
            let BranchOwnershipAnswer::Table {
                version: page_version,
                total: page_total,
                entries: page,
            } = answer
            else {
                return Err(Report::new(BranchOwnershipError::UnexpectedAnswer));
            };
            if version.is_some_and(|version| version != page_version)
                || total.is_some_and(|total| total != page_total)
                || (page.is_empty() && offset < page_total)
            {
                return Err(Report::new(BranchOwnershipError::UnexpectedAnswer));
            }
            entries.extend(page);
            let received = u64::try_from(entries.len())
                .map_err(|_| Report::new(BranchOwnershipError::UnexpectedAnswer))?;
            if received > page_total {
                return Err(Report::new(BranchOwnershipError::UnexpectedAnswer));
            }
            if received == page_total {
                return BranchTableView::replace_from_wire(owner, page_version, entries)
                    .ok_or_else(|| Report::new(BranchOwnershipError::UnexpectedAnswer));
            }
            version = Some(page_version);
            total = Some(page_total);
        }
    }

    fn branch_partition_owner(
        &self,
        subject: &BranchPartitionSubject,
    ) -> error_stack::Result<ClusterNodeName, BranchOwnershipError> {
        // The service is installed from the committed placement before the rest of the
        // execution swaps. A source may ask for a branch during that handoff window; its
        // owner must be the one this service is already prepared to answer for.
        Ok(self
            .branch_partition_service(subject)?
            .scheduled_owner
            .clone())
    }

    fn serves_branch_partition(&self, subject: &BranchPartitionSubject) -> bool {
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return false;
        };
        self.branch_partition_owner(subject).as_ref().ok() == Some(dispatcher.local_node_id())
    }

    async fn send_branch_ownership_request(
        &self,
        subject: &BranchPartitionSubject,
        request: BranchOwnershipRequest,
    ) -> error_stack::Result<BranchOwnershipAnswer, BranchOwnershipError> {
        let place_started =
            matches!(&request, BranchOwnershipRequest::Place { .. }).then(Instant::now);
        let owner = self.branch_partition_owner(subject)?;
        let dispatcher = self
            .inner
            .remote_dispatcher
            .load_full()
            .ok_or_else(|| Report::new(BranchOwnershipError::Unavailable))?;
        let owner_local = dispatcher.local_node_id() == &owner;
        let result = if owner_local {
            self.answer_branch_ownership(dispatcher.local_node_id(), request)
                .await
                .map_err(BranchOwnershipError::Refused)
        } else {
            dispatcher
                .request(&owner, request)
                .await
                .change_context(BranchOwnershipError::Request)?
                .result
                .map_err(BranchOwnershipError::from)
        };
        let answer = result.map_err(Report::new);
        if let (Some(started), Ok(_)) = (place_started, &answer) {
            tracing::debug!(
                owner_local,
                wait_micros = ?started.elapsed().as_micros(),
                "branch place decision answered"
            );
        }
        answer
    }

    /// Called at the entry point while it holds the one source record and its acknowledgement.
    pub(super) async fn place_entrypoint_branch(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
        accepted_at: Timestamp,
        request: u64,
    ) -> error_stack::Result<u64, BranchOwnershipError> {
        let subject = self.branch_partition_subject(domain, parametrizer, key)?;
        let dispatcher = self
            .inner
            .remote_dispatcher
            .load_full()
            .ok_or_else(|| Report::new(BranchOwnershipError::Unavailable))?;
        let source = dispatcher.local_node_id().clone();
        let answer = self
            .send_branch_ownership_request(
                &subject,
                BranchOwnershipRequest::Place {
                    subject: subject.clone(),
                    key: BranchKey::to_remote_key(&Some(key.clone())),
                    source,
                    request,
                    mode: BranchPlaceMode::EvictBusy,
                    accepted_at,
                },
            )
            .await?;
        let BranchOwnershipAnswer::Placed { incarnation, .. } = answer else {
            return Err(Report::new(BranchOwnershipError::UnexpectedAnswer));
        };
        let service = self.branch_partition_service(&subject)?;
        let current_owner = self.branch_partition_owner(&subject)?;
        let needs_refresh = {
            let view = service.view.load();
            view.owner.as_ref() != Some(&current_owner)
                || view.entry(key).map(|entry| entry.incarnation) != Some(incarnation)
        };
        if needs_refresh {
            self.refresh_branch_partition_view(domain, parametrizer, key)
                .await?;
        }
        // A handoff may have happened while the answer or the full table was in flight.
        // Do not hand the entry point an incarnation that the current owner no longer holds.
        if self.entrypoint_branch_incarnation(domain, parametrizer, key)? != Some(incarnation) {
            return Err(Report::new(BranchOwnershipError::Unavailable));
        }
        Ok(incarnation)
    }

    pub(super) async fn report_branch_activity(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
        incarnation: u64,
        source: BranchActivitySource,
        accepted_at: Timestamp,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        let subject = self.branch_partition_subject(domain, parametrizer, key)?;
        let answer = self
            .send_branch_ownership_request(
                &subject,
                BranchOwnershipRequest::Report {
                    subject: subject.clone(),
                    key: BranchKey::to_remote_key(&Some(key.clone())),
                    incarnation,
                    source,
                    accepted_at,
                },
            )
            .await?;
        if !matches!(answer, BranchOwnershipAnswer::Reported) {
            return Err(Report::new(BranchOwnershipError::UnexpectedAnswer));
        }
        Ok(())
    }

    /// Build one node-local view per scheduled partition before its execution tasks start. A
    /// partition assigned here restores the only mutable registry from the ordinary lifecycle
    /// checkpoint, which also carries through backup, handoff and replica failover.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a schedule or stop retires one installed partition service"
        )
    )]
    async fn retire_parametrizer_partition_service(&self, key: &DomainNodeUnitRef, persist: bool) {
        let Some((_, service)) = self.inner.parametrizer_partitions.remove(key) else {
            return;
        };
        self.retire_parametrizer_partition_service_handle(service, persist)
            .await;
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "one removed partition service stops its maintenance and withdraws its \
                      metric owners"
        )
    )]
    async fn retire_parametrizer_partition_service_handle(
        &self,
        service: Arc<ParametrizerPartitionService>,
        persist: bool,
    ) {
        let maintenance = service.maintenance.lock().take();
        if let Some(maintenance) = maintenance {
            maintenance.abort();
            if let Err(error) = maintenance.await {
                tracing::debug!(?error, "retired branch maintenance task ended");
            }
        }
        let _claiming = service.claims.lock().await;
        let mut guard = service.owner.lock().await;
        if let Some(owner) = guard.as_mut() {
            if persist && let Err(error) = self.persist_partition_registry(owner) {
                self.events().report_error(format!(
                    "failed to persist parametrizer partition at stop: {error:#}"
                ));
            }
            for entry in owner.registry.snapshot_entries() {
                self.observe_owned_branch_removed(
                    &owner.subject.domain,
                    &owner.subject.parametrizer,
                    &entry.key,
                    None,
                );
            }
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a domain stop ends its installed partition services once"
        )
    )]
    pub(super) async fn stop_parametrizer_partition_services(&self, domain: &DomainName) {
        let keys = self
            .inner
            .parametrizer_partitions
            .iter()
            .filter(|service| &service.key().entity.domain == domain)
            .map(|service| service.key().clone())
            .collect::<Vec<_>>();
        for key in keys {
            let Some((_, service)) = self.inner.parametrizer_partitions.remove(&key) else {
                continue;
            };
            service.stop_relay_parts();
            self.retire_parametrizer_partition_service_handle(service, true)
                .await;
        }
        self.retire_previous_parametrizer_partitions(Some(domain))
            .await;
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a failed schedule application clears its temporary partition services"
        )
    )]
    pub(super) async fn clear_parametrizer_partitions(&self, domain: &DomainName) {
        let keys = self
            .inner
            .parametrizer_partitions
            .iter()
            .filter(|service| &service.key().entity.domain == domain)
            .map(|service| service.key().clone())
            .collect::<Vec<_>>();
        for key in keys {
            self.retire_parametrizer_partition_service(&key, false)
                .await;
        }
    }

    /// A prepared revision can coexist with old entry points on another node. Once the
    /// cluster activates, those old requests are gone and their owners can be retired.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "cluster activation or domain teardown retires prior epoch services once"
        )
    )]
    pub(crate) async fn retire_previous_parametrizer_partitions(
        &self,
        domain: Option<&DomainName>,
    ) {
        let keys = self
            .inner
            .previous_parametrizer_partitions
            .iter()
            .filter(|service| domain.is_none_or(|domain| &service.key().0.entity.domain == domain))
            .map(|service| service.key().clone())
            .collect::<Vec<_>>();
        for key in keys {
            if let Some((_, service)) = self.inner.previous_parametrizer_partitions.remove(&key) {
                self.retire_parametrizer_partition_service_handle(service, false)
                    .await;
            }
        }
    }

    /// Asks `holder` to forget `key`, which this partition took over from it, and then withdraws
    /// the owner's mark that the holder still has to.
    ///
    /// While this node's capture holds the domain, the holder keeps the key for its own capture. It
    /// is not asked then, and the owner keeps its mark, so its maintenance asks after the pause.
    /// Nothing waits here for that: this node's capture of the partition needs the caller's `turn`.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "repartition forgets a moved key after its new owner persists it"
        )
    )]
    async fn forget_claimed_partition_key(
        &self,
        service: &ParametrizerPartitionService,
        _turn: &MutexGuard<'_, ()>,
        key: &BranchKey,
        holder: Unit,
    ) -> error_stack::Result<FormerPartitionForget, PartitionClaimError> {
        if self.is_domain_held_for_capture(&service.subject.domain) {
            return Ok(FormerPartitionForget::Withheld);
        }
        let claim = service.claim_from(holder);
        self.request_partition_forget(&claim, &ForgetPage::of(key, holder))
            .await?;
        if let Some(owner) = service.owner.lock().await.as_mut()
            && let Some(entry) = owner.table.branches.get_mut(key)
            && entry.pending_forget == Some(holder)
        {
            entry.pending_forget = None;
        }
        Ok(FormerPartitionForget::Confirmed)
    }

    /// Takes `key` over from the partition that may still hold it outside its place, so that this
    /// partition goes on with the key's branch rather than starting the key afresh. The branch
    /// keeps its incarnation and its activity; the acceptance at `accepted_at` of a record that
    /// asks for the key counts as activity too.
    ///
    /// Returns the partition that gave the branch away, which the caller then has forget it. The
    /// branch stays here at least until that is done, so a record that asked for it finds it.
    /// Returns nothing when no other partition holds the key.
    ///
    /// The caller holds the partition's `turn` to claim. The owner is held only to read or change
    /// it, never while another partition answers: that partition may be claiming a key from this
    /// one, and each then answers the other.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a moved key is claimed once per repartition epoch"
        )
    )]
    async fn claim_partition_key(
        &self,
        service: &ParametrizerPartitionService,
        _turn: &MutexGuard<'_, ()>,
        key: &BranchKey,
        accepted_at: Option<Timestamp>,
    ) -> Result<Option<Unit>, RemoteOperationFailure> {
        let not_ready = || RemoteOperationFailure::not_ready(subject_failure(&service.subject));
        // An installation may have replaced this service while the caller waited for its turn. The
        // service that now decides for the partition claims the key itself.
        let installed = self
            .branch_partition_service(&service.subject)
            .map_err(|_| not_ready())?;
        if installed.generation != service.generation {
            return Err(not_ready());
        }
        let transition = {
            let mut guard = service.owner.lock().await;
            let owner = guard.as_mut().ok_or_else(not_ready)?;
            let Some(transition) = owner.transition_to_claim(key).cloned() else {
                return Ok(None);
            };
            if !service.claim_steps_are_settled(owner, self) {
                // A branch taken over stays until it was forgotten, which waits for every follower.
                // So this partition takes over no further one while its followers are behind, nor
                // while a later owner's registry stays stored.
                let _backup_publication = self.backup_publication(&service.subject.domain);
                self.settle_claim_step(service, owner, None).await?;
            }
            transition
        };
        let released = self.release_moved_key(service, &transition, key).await;
        let mut guard = service.owner.lock().await;
        let owner = guard.as_mut().ok_or_else(not_ready)?;
        let released = match released {
            Ok(released) => released,
            // A transition retires once no partition holds a key outside its place, so a claim
            // that outlived its transition had nothing to take over.
            Err(_) if owner.transition.is_none() => None,
            Err(failure) => return Err(failure),
        };
        let Some(released) = released else {
            return Ok(None);
        };
        self.admit_released_branch(service, owner, key, &released, accepted_at)
            .await?;
        Ok(Some(released.holder))
    }

    /// Asks the partition that holds `key` outside its place to release it to the partition of
    /// `service`. Returns what it released, or nothing when no other partition holds the key.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a moved key is claimed once per repartition epoch"
        )
    )]
    async fn release_moved_key(
        &self,
        service: &ParametrizerPartitionService,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
    ) -> Result<Option<ReleasedFromPartition>, RemoteOperationFailure> {
        let subject = &service.subject;
        let failed = |error: Report<PartitionClaimError>| {
            RemoteOperationFailure::failed(subject_failure(subject), format!("{error:#}"))
        };
        let entity = partition_key(subject).entity.node;
        let holder = if transition.needs_key_lookup() {
            self.locate_partition_key(&subject.domain, &entity, transition, key)
                .await
                .map_err(failed)?
        } else {
            transition.previous.unit_of(&Some(key.clone())).ok()
        };
        let Some(holder) = holder.filter(|holder| *holder != subject.unit) else {
            return Ok(None);
        };
        if self
            .partition_unit_owner(&subject.domain, &entity, holder)
            .is_err()
        {
            // A stopped domain can restart with fewer partitions. Its old units were
            // retired at STOP, so there is no live branch to claim from them.
            return Ok(None);
        }
        let claim = service.claim_from(holder);
        let outcome = self
            .request_partition_release(&claim, key)
            .await
            .map_err(failed)?;
        match outcome {
            PartitionClaimOutcome::NotHeld => Ok(None),
            PartitionClaimOutcome::Released {
                key: ReleasedKey::Branch(branch),
                ..
            } if branch.checkpoints.is_empty() => {
                Ok(Some(ReleasedFromPartition { holder, branch }))
            }
            _ => Err(RemoteOperationFailure::rejected(subject_failure(subject))),
        }
    }

    /// Installs the branch of `key` that another partition released, stores it and tells the
    /// partition's followers, after which its holder may forget it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a moved key is claimed once per repartition epoch"
        )
    )]
    async fn admit_released_branch(
        &self,
        service: &ParametrizerPartitionService,
        owner: &mut ParametrizerPartition,
        key: &BranchKey,
        released: &ReleasedFromPartition,
        accepted_at: Option<Timestamp>,
    ) -> Result<(), RemoteOperationFailure> {
        let _backup_publication = self.backup_publication(&owner.subject.domain);
        let last_activity = match accepted_at {
            Some(accepted_at) => released.branch.last_activity.max(accepted_at),
            None => released.branch.last_activity,
        };
        let publication = owner.admit_claimed(
            key.clone(),
            last_activity,
            released.branch.incarnation,
            released.holder,
        );
        for change in &publication.changes {
            let Some(changed_key) = BranchKey::from_remote_key(change.key.clone())
                .ok()
                .flatten()
            else {
                continue;
            };
            match change.kind {
                BranchDecisionKind::Create => self.observe_owned_branch_created(
                    &owner.subject.domain,
                    &owner.subject.parametrizer,
                    &changed_key,
                ),
                BranchDecisionKind::Remove => self.observe_owned_branch_removed(
                    &owner.subject.domain,
                    &owner.subject.parametrizer,
                    &changed_key,
                    Some(BranchEvictionReason::Lru),
                ),
                BranchDecisionKind::Keep
                | BranchDecisionKind::Drain
                | BranchDecisionKind::Record => {}
            }
        }
        self.settle_claim_step(service, owner, Some(&publication))
            .await
    }

    /// Stores what one step of a claim changed in this partition, and tells every running
    /// follower.
    ///
    /// That can fail on the way, or end early together with the request it belongs to, as when an
    /// entry point stops. A follower that has not confirmed the step by then stays behind, and the
    /// next step or the owner's maintenance sends it the complete table.
    ///
    /// Where the store keeps the registry of a later owner, the step is refused: the branch stays
    /// with the partition that holds it, and the other side asks the later owner.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a claimant takes over, releases or forgets one moved branch key"
        )
    )]
    async fn settle_claim_step(
        &self,
        service: &ParametrizerPartitionService,
        owner: &mut ParametrizerPartition,
        change: Option<&BranchTablePublication>,
    ) -> Result<(), RemoteOperationFailure> {
        let registry = self.persist_partition_registry(owner).map_err(|error| {
            RemoteOperationFailure::failed(subject_failure(&owner.subject), format!("{error:#}"))
        })?;
        if registry == RegistrySave::Superseded {
            return Err(RemoteOperationFailure::not_ready(subject_failure(
                &owner.subject,
            )));
        }
        service.publish_table(owner, change, self).await
    }

    /// Keep a moved key durable at its old owner until the claimant has stored its own
    /// lifecycle checkpoint. Repeated release and forget requests have the same answer.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a claimant releases or forgets one moved branch key"
        )
    )]
    pub(super) async fn answer_parametrizer_partition_claim(
        &self,
        subject: &PartitionClaimSubject,
        key: Option<BranchKey>,
        step: PartitionClaimStep,
    ) -> Result<PartitionTransitionAnswer, RemoteOperationFailure> {
        let failure_subject = RemoteOperationSubject::Entity {
            domain: subject.domain.clone(),
            entity: subject.entity.clone(),
        };
        let Some(key) = key else {
            return Err(RemoteOperationFailure::rejected(failure_subject));
        };
        let partition = BranchPartitionSubject {
            domain: subject.domain.clone(),
            parametrizer: ParametrizerName::from(&subject.entity.identifier),
            unit: subject.holder,
            epoch: subject.epoch,
        };
        let service = self
            .branch_partition_service(&partition)
            .map_err(|_| RemoteOperationFailure::not_ready(failure_subject.clone()))?;
        let mut guard = service.owner.lock().await;
        let owner = guard
            .as_mut()
            .ok_or_else(|| RemoteOperationFailure::not_ready(failure_subject.clone()))?;
        if owner.subject != partition || subject.holder == subject.claimant {
            return Err(RemoteOperationFailure::not_ready(failure_subject));
        }
        let Some(transition) = &owner.transition else {
            // This owner left the transition the claimant is still in, so it holds nothing outside
            // its partition. Refusing would hold back the claimant's record until its node retires
            // the transition too.
            return Ok(match step {
                PartitionClaimStep::Release => {
                    PartitionTransitionAnswer::Claim(PartitionClaimOutcome::NotHeld)
                }
                PartitionClaimStep::Forget => PartitionTransitionAnswer::Forgotten,
            });
        };
        let placed_in = transition.unit.current.unit_of(&Some(key.clone())).ok();
        if transition.unit.epoch != subject.epoch || placed_in != Some(subject.claimant) {
            return Err(RemoteOperationFailure::not_ready(failure_subject));
        }
        let _backup_publication = self.backup_publication(&subject.domain);
        let (answer, change) = match step {
            PartitionClaimStep::Release => {
                let (outcome, change) = owner.release(&key);
                (PartitionTransitionAnswer::Claim(outcome), change)
            }
            PartitionClaimStep::Forget => {
                (PartitionTransitionAnswer::Forgotten, owner.forget(&key))
            }
        };
        if matches!(step, PartitionClaimStep::Forget) && change.is_some() {
            self.observe_owned_branch_removed(&subject.domain, &partition.parametrizer, &key, None);
        }
        // A released branch is stored even when this release changes nothing, since the one that
        // did may have failed to store it.
        if change.is_some()
            || matches!(
                answer,
                PartitionTransitionAnswer::Claim(PartitionClaimOutcome::Released { .. })
            )
            || !service.claim_steps_are_settled(owner, self)
        {
            self.settle_claim_step(&service, owner, change.as_ref())
                .await?;
        }
        Ok(answer)
    }

    /// Store the registry of `owner` and offer it to the partition's replicas, unless it is stored as
    /// it stands.
    ///
    /// The published schema identity places the registry, and `owner` itself says which history it
    /// forms it in.
    fn persist_partition_registry(
        &self,
        owner: &mut ParametrizerPartition,
    ) -> error_stack::Result<RegistrySave, BranchOwnershipError> {
        let lsm = owner.registry.version();
        if lsm <= owner.last_persisted_lsm {
            return Ok(RegistrySave::Stored);
        }
        let mut placement = self
            .owner_state_placement_for_unit(
                &owner.subject.domain,
                RuntimeStateKind::BranchLru,
                ModelKind::Parametrizer,
                ModelName::from(&owner.subject.parametrizer),
                owner.subject.unit,
                None,
            )
            .change_context(BranchOwnershipError::StatePlacement)?;
        placement.checkpoint_lineage = owner.checkpoint_lineage.clone();
        let registry = owner.registry_checkpoint()?;
        let saved = match self.persist_branch_lru_snapshot(placement, registry) {
            Ok(()) => {
                owner.last_persisted_lsm = lsm;
                RegistrySave::Stored
            }
            Err(error) => {
                let BranchLruSnapshotError::Superseded { .. } = error.current_context() else {
                    return Err(error.change_context(BranchOwnershipError::Persist));
                };
                tracing::debug!(
                    domain = owner.subject.domain.as_str(),
                    parametrizer = owner.subject.parametrizer.as_str(),
                    unit = ?owner.subject.unit,
                    lsm,
                    "the registry of a partition's later owner stays stored"
                );
                RegistrySave::Superseded
            }
        };
        owner.last_save = saved;
        Ok(saved)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod owner_history_tests;

#[cfg(test)]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests {
    use meticulous::ResultExt as _;

    use super::{
        tests::{at, subject, tenant},
        *,
    };

    #[test]
    fn shuttle_a_follower_sees_whole_eviction_and_a_late_report_cannot_revive_it() {
        nervix_model_harness::shuttle::check_dfs(
            || {
                shuttle::future::block_on(async {
                    let a = tenant("A");
                    let b = tenant("B");
                    let mut owner = ParametrizerPartition::new(
                        subject(),
                        NonZeroUsize::new(1).expect("positive limit"),
                        std::time::Duration::from_secs(60),
                        Vec::new(),
                        BranchRegistry::new(),
                        nervix_models::CheckpointLineage::new(1).into(),
                    );
                    let first = owner.place(a.clone(), at(1));
                    let old = first.incarnation;
                    let service = ParametrizerPartitionService::new(
                        subject(),
                        Some(owner),
                        ClusterNodeName::parse("node-1").expect("valid owner"),
                        RelayPartitioning::Whole,
                        1,
                        None,
                    );
                    let writer = service.clone();
                    let b_writer = b.clone();
                    let a_report = a.clone();
                    let publishing = nervix_primitives::task::spawn(async move {
                        let mut guard = writer.owner.lock().await;
                        let owner = guard.as_mut().expect("this node owns the partition");
                        let placed = owner.place(b_writer, at(2));
                        writer.publish(&placed.publication.expect("capacity changes the table"));
                        assert!(!owner.report(&a_report, old, at(3)).0);
                    });
                    let reading = service.clone();
                    let a_reader = a.clone();
                    let b_reader = b.clone();
                    let observing = nervix_primitives::task::spawn(async move {
                        let view = reading.view.load_full();
                        assert_ne!(
                            view.entry(&a_reader).is_some(),
                            view.entry(&b_reader).is_some()
                        );
                    });
                    publishing.await.assured("the owner finishes publication");
                    observing.await.assured("the follower finishes its read");
                    let final_view = service.view.load();
                    assert!(final_view.entry(&a).is_none());
                    assert!(final_view.entry(&b).is_some());
                });
            },
            Some(1000),
        );
    }
}
