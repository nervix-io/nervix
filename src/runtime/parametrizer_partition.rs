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

mod counted_view;
mod expiry;
#[cfg(test)]
pub(super) mod follower_tests;
mod followers;
mod install;
mod installed;
mod lifecycle_offers;
mod maintenance;
#[cfg(test)]
mod named_branch_tests;
mod publication;
mod requests;
#[cfg(test)]
mod test_fixtures;
mod transition;
#[cfg(all(test, feature = "shuttle"))]
mod transition_shuttle_tests;
#[cfg(test)]
mod transition_tests;

use arch_into::ArchInto as _;
use counted_view::{
    BranchViewEntry, BranchViewMap, ChangedView, CountDecision, FormerViews, ViewCounts,
};
use error_stack::{Report, ResultExt as _};
use imbl::{GenericHashMap, shared_ptr::DefaultSharedPtr};
pub(in crate::runtime) use installed::InstalledPartitions;
use meticulous::OptionExt as _;
use nervix_interconnect::{
    BranchDecisionChange, BranchDecisionKind, BranchOwnershipAnswer, BranchOwnershipRequest,
    BranchOwnershipResponse, BranchPartitionSubject, BranchPlaceMode, BranchPublicationRequest,
    BranchReference, BranchTableEntryWire, BranchTablePageRequest, BranchTablePublication,
    BranchTableStanding, HeldBranchTable, PartitionClaimOutcome, PartitionClaimStep,
    PartitionClaimSubject, PoolClass, ReleasedBranch, ReleasedKey, RemoteOperationFailure,
    RemoteOperationSubject, RuntimeStateKind,
};
use nervix_models::{
    ClusterNodeName, DomainName, DomainNodeRef, DomainNodeUnitRef, ModelKind, ModelName, NodeRef,
    ParametrizerName, PartitionEpochNumber, Timestamp, Unit, parse_duration_text,
};
use nervix_primitives::{
    publication::ArcSwap,
    sync::{Arc, Mutex, MutexGuard, Notify, StdArc, blocking, watch},
    task::AbortOnDropHandle,
    time::Instant,
};
use nervix_recovery::Reported as _;
#[cfg(test)]
pub(super) use test_fixtures::TestBranchPartition;

use self::{followers::PartitionFollowers, transition::OwnerTransition};
use super::{
    BranchKey, BranchRegistry, BranchSnapshotEntry, CheckpointLineageHandle, DomainClockLifecycle,
    NodeSave, PersistedRuntimeStateEntry, RelayPartitioning, Runtime,
    branch_lru_state::{BranchLruSnapshotError, encode_branch_lru_snapshot},
    branch_work::{BranchHold, BranchStanding, BranchWork, DecidingView, WorkOrigin},
    partition_claims::{PartitionClaimError, UnitPartitionTransition},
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct BranchTableEntry {
    pub(super) incarnation: u64,
    standing: BranchTableStanding,
    /// The partition this owner took the branch over from, until that partition confirms it forgot
    /// the branch. The branch stays here at least until then. Only an owner in a partition
    /// transition reads it.
    pending_forget: Option<Unit>,
}

impl BranchTableEntry {
    fn living(incarnation: u64) -> Self {
        Self {
            incarnation,
            standing: BranchTableStanding::Living,
            pending_forget: None,
        }
    }

    /// Whether the branch takes input here: it neither drains nor goes to another partition.
    pub(super) fn is_living(&self) -> bool {
        self.standing == BranchTableStanding::Living
    }
}

/// The owner's immutable publication. Only the owner constructs its next value.
#[derive(Clone, Default)]
pub(super) struct BranchTable {
    pub(super) branches: BranchMap,
    pub(super) version: u64,
}

impl BranchTable {
    /// The table whose pages carried `entries`. `None` when one of them names no branch.
    fn from_wire(version: u64, entries: Vec<BranchTableEntryWire>) -> Option<Self> {
        let mut branches = BranchMap::default();
        for entry in entries {
            let key = BranchKey::from_remote_key(entry.key).ok().flatten()?;
            branches.insert(
                key,
                BranchTableEntry {
                    incarnation: entry.incarnation,
                    standing: entry.standing,
                    pending_forget: None,
                },
            );
        }
        Some(Self { branches, version })
    }

    /// Whether a claimant took the branch of `key` over, so that it only waits to be forgotten.
    fn is_released(&self, key: &BranchKey) -> bool {
        self.branches
            .get(key)
            .is_some_and(|entry| entry.standing == BranchTableStanding::Released)
    }

    /// Whether the partition the branch of `key` was taken over from has yet to forget it.
    fn awaits_forget(&self, key: &BranchKey) -> bool {
        self.branches
            .get(key)
            .is_some_and(|entry| entry.pending_forget.is_some())
    }
}

/// A partition's complete table as `owner` published it, for a node that follows it.
pub(super) struct OwnersTable {
    owner: ClusterNodeName,
    table: BranchTable,
}

/// The one view this cluster node keeps of a partition's published table. It has no eviction
/// method and receives only the owner's typed decisions or its complete resynchronization. Beside
/// each branch the table holds, it keeps the count of what the branch has in motion on this node.
#[derive(Clone, Default)]
pub(super) struct BranchTableView {
    branches: BranchViewMap,
    pub(super) version: u64,
    owner: Option<ClusterNodeName>,
    /// How many times the owner's news changed this node's view of the partition. Two tables of an
    /// owner that started again can have the same version, and this tells them apart.
    heard: u64,
}

impl BranchTableView {
    pub(super) fn entry(&self, key: &BranchKey) -> Option<BranchTableEntry> {
        self.branches.get(key)?.decision()
    }

    /// Every branch the table holds, with what the owner decided about it.
    pub(super) fn decided(&self) -> impl Iterator<Item = (&BranchKey, BranchTableEntry)> {
        self.branches
            .iter()
            .filter_map(|(key, entry)| Some((key, entry.decision()?)))
    }

    /// The count of what `key`'s branch of `incarnation` has in motion on this node, when this
    /// view knows that lifetime.
    pub(super) fn work(&self, key: &BranchKey, incarnation: u64) -> Option<&BranchWork> {
        self.branches.get(key)?.work(incarnation)
    }

    /// The count of `key`'s branch, if the table holds one that takes input.
    fn living(&self, key: &BranchKey) -> Option<&BranchWork> {
        match self.branches.get(key)? {
            BranchViewEntry::Decided { decision, work } if decision.is_living() => Some(work),
            BranchViewEntry::Decided { .. } | BranchViewEntry::Awaited(_) => None,
        }
    }

    /// The count of `key`'s branch, if the table holds one that drains.
    fn draining(&self, key: &BranchKey) -> Option<&BranchWork> {
        match self.branches.get(key)? {
            BranchViewEntry::Decided { decision, work }
                if decision.standing == BranchTableStanding::Draining =>
            {
                Some(work)
            }
            BranchViewEntry::Decided { .. } | BranchViewEntry::Awaited(_) => None,
        }
    }

    /// This view after `publication`, or `None` when the change does not lead on from this view. A
    /// view at another revision than the one the change follows either missed a change before it or
    /// already has it.
    fn apply(
        &self,
        publication: &BranchTablePublication,
        counts: &ViewCounts<'_>,
    ) -> Option<ChangedView> {
        if publication.follows != self.version {
            return None;
        }
        let mut view = self.clone();
        let mut decisions = Vec::with_capacity(publication.changes.len());
        for change in &publication.changes {
            let key = BranchKey::from_remote_key(change.key.clone())
                .ok()
                .flatten()?;
            match change.kind {
                BranchDecisionKind::Create => {
                    let work = match self.work(&key, change.incarnation) {
                        Some(work) => work.clone(),
                        None => counts.entering(&key, change.incarnation),
                    };
                    if let Some(replaced) = view.branches.remove(&key) {
                        for replaced in replaced.works() {
                            if !replaced.is(&work) {
                                decisions.push(CountDecision::Removed(replaced.clone()));
                            }
                        }
                    }
                    decisions.push(CountDecision::Entered(work.clone()));
                    view.branches.insert(
                        key,
                        BranchViewEntry::Decided {
                            decision: BranchTableEntry::living(change.incarnation),
                            work,
                        },
                    );
                }
                BranchDecisionKind::Keep => {
                    // The key of an inherited branch names the external shard it came from last,
                    // which is no part of its identity, so the entry is stored under the new key.
                    let kept = view.branches.remove(&key)?;
                    if kept.decision()?.incarnation != change.incarnation {
                        return None;
                    }
                    view.branches.insert(key, kept);
                }
                BranchDecisionKind::Release | BranchDecisionKind::Drain => {
                    let BranchViewEntry::Decided { decision, work } =
                        view.branches.get_mut(&key)?
                    else {
                        return None;
                    };
                    if decision.incarnation != change.incarnation {
                        return None;
                    }
                    if change.kind == BranchDecisionKind::Drain {
                        decision.standing = BranchTableStanding::Draining;
                        decisions.push(CountDecision::Drains(work.clone()));
                    } else {
                        // What the branch has in motion here goes on, and the partition that
                        // claims the key decides about the branch next.
                        decision.standing = BranchTableStanding::Released;
                    }
                }
                BranchDecisionKind::Remove => {
                    let held = view
                        .entry(&key)
                        .is_some_and(|entry| entry.incarnation == change.incarnation);
                    if held && let Some(removed) = view.branches.remove(&key) {
                        for removed in removed.works() {
                            decisions.push(CountDecision::Removed(removed.clone()));
                        }
                    }
                }
            }
        }
        view.version = publication.version;
        view.heard = self.heard_once_more();
        Some(ChangedView { view, decisions })
    }

    fn heard_once_more(&self) -> u64 {
        self.heard
            .checked_add(1)
            .assured("a node hears fewer than 2^64 changes of one partition")
    }

    /// The view that holds exactly what `followed` does, and keeps this one's counts.
    fn following(&self, followed: &OwnersTable, counts: &ViewCounts<'_>) -> ChangedView {
        let mut view = Self {
            branches: BranchViewMap::default(),
            version: followed.table.version,
            owner: Some(followed.owner.clone()),
            heard: self.heard_once_more(),
        };
        let mut decisions = Vec::new();
        for (key, decision) in &followed.table.branches {
            let known = self.work(key, decision.incarnation);
            let work = match known {
                Some(work) => work.clone(),
                None => counts.entering(key, decision.incarnation),
            };
            match (decision.standing, known) {
                (BranchTableStanding::Living, Some(_)) => {
                    decisions.push(CountDecision::Lives(work.clone()));
                }
                (BranchTableStanding::Living, None) => {
                    decisions.push(CountDecision::Entered(work.clone()));
                }
                (BranchTableStanding::Draining, known) => {
                    if known.is_none() {
                        decisions.push(CountDecision::Entered(work.clone()));
                    }
                    decisions.push(CountDecision::Drains(work.clone()));
                }
                (BranchTableStanding::Released, _) => {}
            }
            view.branches.insert(
                key.clone(),
                BranchViewEntry::Decided {
                    decision: *decision,
                    work,
                },
            );
        }
        for (key, entry) in &self.branches {
            for work in entry.works() {
                if view.work(key, work.incarnation()).is_none() {
                    decisions.push(CountDecision::Removed(work.clone()));
                }
            }
        }
        ChangedView { view, decisions }
    }

    /// The branches this view counts, for a view installed in its place. What their partition
    /// decides about them is known there only once its table arrives.
    fn awaiting_its_table(&self) -> Self {
        let mut branches = BranchViewMap::default();
        for (key, entry) in &self.branches {
            branches.insert(
                key.clone(),
                BranchViewEntry::Awaited(entry.works().to_vec()),
            );
        }
        Self {
            branches,
            version: 0,
            owner: None,
            heard: 0,
        }
    }
}

/// The only mutable branch registry for one scheduled partition. Its value is unit because the
/// branch's actual runtime parts remain with their follower units until the later migration tasks.
pub(super) struct ParametrizerPartition {
    pub(super) registry: BranchRegistry<BranchKey, ()>,
    pub(super) table: BranchTable,
    pub(super) subject: BranchPartitionSubject,
    pub(super) limit: NonZeroUsize,
    pub(super) ttl: std::time::Duration,
    /// Every node that hears this owner's decisions: those that run a part of the domain's graph,
    /// and those that placed a branch or read the table without running one.
    followers: PartitionFollowers,
    /// Which of the branches' nodes this owner asks what they have in motion, and what it knows of
    /// their answers.
    expiry: expiry::BranchExpiry,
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

    /// The branches that count towards the limit, the least recently active first. A draining branch
    /// keeps its place until it is removed, and one released to the partition that claims its key has
    /// a place there.
    fn active_branches(&self) -> impl Iterator<Item = &BranchKey> {
        self.registry
            .branches()
            .map(|(key, _)| key)
            .filter(|key| !self.table.is_released(key))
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
        registry: BranchRegistry<BranchKey, ()>,
        checkpoint_lineage: CheckpointLineageHandle,
    ) -> Self {
        let mut table = BranchTable {
            version: registry.version(),
            ..BranchTable::default()
        };
        for entry in registry.snapshot_entries() {
            table
                .branches
                .insert(entry.key, BranchTableEntry::living(entry.incarnation));
        }
        Self {
            registry,
            table,
            subject,
            limit,
            ttl,
            expiry: expiry::BranchExpiry::new(&followers),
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
            .snapshot_entries()
            .into_iter()
            .map(|entry| BranchSnapshotEntry {
                key: Some(entry.key),
                last_ingestion: entry.last_ingestion,
                incarnation: entry.incarnation,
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
    /// [`Self::finish_restore`] follows the checkpoint's final entry.
    fn restore_entry(&mut self, key: BranchKey, last_ingestion: Timestamp, incarnation: u64) {
        self.limit_needs_trim = true;
        self.registry
            .insert_restored(key.clone(), last_ingestion, incarnation, ());
        self.table
            .branches
            .insert(key, BranchTableEntry::living(incarnation));
    }

    /// Install the revision of a checkpoint whose every branch has been restored.
    fn finish_restore(&mut self, version: u64) {
        self.registry.settle_restored_order();
        self.registry.set_version(version);
        self.table.version = version;
    }

    fn is_living(&self, key: &BranchKey) -> bool {
        self.table
            .branches
            .get(key)
            .is_none_or(BranchTableEntry::is_living)
    }

    /// Give the registry its next revision, for a decision that changes a branch's standing alone.
    fn advance_revision(&mut self) {
        let version = self
            .registry
            .version()
            .checked_add(1)
            .verified("a changed branch has room for its next registry revision");
        self.registry.set_version(version);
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
            !table.is_released(key)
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
                // is an upper bound on the places taken, including any branch released to another
                // partition. In either case no eviction candidate or full scan is needed.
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
                    self.table.branches.insert(key.clone(), entry);
                    self.publish_changes(vec![BranchDecisionChange {
                        key: BranchKey::to_remote_key(&Some(key.clone())),
                        incarnation,
                        kind: BranchDecisionKind::Keep,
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
                self.registry.insert_changed(key.clone(), accepted_at, ());
                let incarnation = self
                    .registry
                    .incarnation_of(&key)
                    .verified("the branch was inserted into this registry");
                self.table
                    .branches
                    .insert(key.clone(), BranchTableEntry::living(incarnation));
                changes.push(BranchDecisionChange {
                    key: BranchKey::to_remote_key(&Some(key)),
                    incarnation,
                    kind: BranchDecisionKind::Create,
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
        self.registry
            .insert_restored(key.clone(), last_activity, incarnation, ());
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
                pending_forget: Some(holder),
                ..BranchTableEntry::living(incarnation)
            },
        );
        if let Some(transition) = self.transition.as_mut() {
            transition.claimed_one();
        }
        changes.push(BranchDecisionChange {
            key: BranchKey::to_remote_key(&Some(key.clone())),
            incarnation,
            kind: BranchDecisionKind::Create,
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
        if !self.is_living(key) || self.registry.incarnation_of(key) != Some(incarnation) {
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
            self.publish_changes(vec![BranchDecisionChange {
                key: BranchKey::to_remote_key(&Some(key.clone())),
                incarnation,
                kind: BranchDecisionKind::Keep,
            }])
        });
        (true, publication)
    }

    /// Gives the branch of `key` to the claimant that asks for it, and keeps it here, released,
    /// until the claimant has it forgotten. A repeated release has the same answer.
    ///
    /// Only a branch held outside its place is given away. Input may have confirmed an inherited
    /// key here since the claimant found it. The branch is this partition's own by then, and the
    /// claimant hears what it would have heard had it looked later: nothing is held for it. So a
    /// released branch always counts as one to move, and the transition waits until it is gone.
    fn release(
        &mut self,
        key: &BranchKey,
    ) -> (PartitionClaimOutcome, Option<BranchTablePublication>) {
        let (Some(incarnation), Some(idle_since)) = (
            self.registry.incarnation_of(key),
            self.registry.idle_since(key),
        ) else {
            return (PartitionClaimOutcome::NotHeld, None);
        };
        let released = self.table.is_released(key);
        let decision = decide_branch_lifetime(
            true,
            released,
            BranchLifetimeIntent::ReleaseForClaim {
                outside_place: self.holds_outside_place(key),
            },
        );
        if decision == BranchLifetimeDecision::Keep && !released {
            return (PartitionClaimOutcome::NotHeld, None);
        }
        // The claimant counts the branch's idle time on. It takes over a draining branch as a
        // living one, whose `TTL` has passed.
        let outcome = PartitionClaimOutcome::Released(ReleasedKey::Branch(ReleasedBranch {
            incarnation,
            last_activity: idle_since,
            checkpoints: Vec::new(),
        }));
        if decision == BranchLifetimeDecision::Keep {
            return (outcome, None);
        }
        if let Some(table_entry) = self.table.branches.get_mut(key) {
            table_entry.standing = BranchTableStanding::Released;
        }
        if let Some(transition) = self.transition.as_mut() {
            transition.gave_one();
        }
        self.advance_revision();
        let publication = self.publish_changes(vec![BranchDecisionChange {
            key: BranchKey::to_remote_key(&Some(key.clone())),
            incarnation,
            kind: BranchDecisionKind::Release,
        }]);
        (outcome, Some(publication))
    }

    fn forget(&mut self, key: &BranchKey) -> Option<BranchTablePublication> {
        let incarnation = self.registry.incarnation_of(key);
        if decide_branch_lifetime(
            incarnation.is_some(),
            self.table.is_released(key),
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
        }]))
    }
}

/// Orders the changes of a partition's view on this node. Each change holds it while the next view is
/// made from the current one and stored, so that every branch keeps its one count and hears the
/// partition's decisions in their order.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "the next view is made from the one the change before it stored",
        key = "one installed partition on this node",
        bound = "one synchronous change of the view; the guard never crosses an await, and only \
                 the counts of the partition's branches are locked under it"
    )
)]
struct ViewUpdates(blocking::Mutex<()>);

impl ViewUpdates {
    fn new() -> Self {
        Self(blocking::Mutex::new(()))
    }

    /// Wait for the change in progress, and hold back the next one until the guard is dropped.
    fn begin(&self) -> blocking::MutexGuard<'_, ()> {
        self.0.lock()
    }

    /// Wait for the change in progress, so that the stored view carries every decision its counts
    /// have heard.
    fn wait_out(&self) {
        drop(self.begin());
    }
}

/// The nodes that read the owner's table on their own, until the owner sends them its decisions
/// too.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "a reader's request names its node, and the owner's next maintenance tick takes \
                  the names",
        key = "one installed partition on its owner's node",
        bound = "one name for each node of the cluster; the guard never crosses an await"
    )
)]
struct TableReaders(blocking::Mutex<BTreeSet<ClusterNodeName>>);

impl TableReaders {
    fn new() -> Self {
        Self(blocking::Mutex::new(BTreeSet::new()))
    }

    fn note(&self, node: &ClusterNodeName) {
        let mut nodes = self.0.lock();
        if !nodes.contains(node) {
            nodes.insert(node.clone());
        }
    }

    fn take(&self) -> BTreeSet<ClusterNodeName> {
        std::mem::take(&mut *self.0.lock())
    }
}

/// A node's one view of a partition, and its owner state only when the schedule places the
/// partition here. Tokio's mutex admits place requests in their arrival order.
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
    view_updates: ViewUpdates,
    /// Where this partition's keys can lie while the partition count changes.
    transition: Option<UnitPartitionTransition>,
    /// The clock of the partition's domain.
    clock: DomainClockLifecycle,
    /// Wakes whoever looks for draining branches that were finished: the partition's owner, or this
    /// node's reports to it. The branches' own counts say which ones were.
    finished: Arc<Notify>,
    readers: TableReaders,
    /// The version of the last table that took a branch from its followers, or replaced the whole
    /// view. Each follower then compares everything it holds with the view.
    changed: watch::Sender<u64>,
    /// The version of the last table that began to drain a branch. Only what makes something in its
    /// branches by itself follows it: every other part finishes what it holds as before.
    drains: watch::Sender<u64>,
    /// How many branches the published table has created, a claimed key's included. The owner's
    /// offers of its registry follow it.
    created: watch::Sender<u64>,
    maintenance: blocking::Mutex<Option<AbortOnDropHandle<()>>>,
}

/// What a partition's service continues on this node: the keys that can move to or from the
/// partition, and the service it is installed in place of.
#[derive(Default)]
pub(super) struct ServiceOrigin<'a> {
    pub(super) transition: Option<UnitPartitionTransition>,
    pub(super) replaced: Option<&'a ParametrizerPartitionService>,
    pub(super) former: FormerViews,
}

impl ParametrizerPartitionService {
    pub(super) fn new(
        subject: BranchPartitionSubject,
        owner: Option<ParametrizerPartition>,
        scheduled_owner: ClusterNodeName,
        partitioning: RelayPartitioning,
        generation: u64,
        clock: DomainClockLifecycle,
        origin: ServiceOrigin<'_>,
    ) -> Arc<Self> {
        let ServiceOrigin {
            transition,
            replaced,
            former,
        } = origin;
        // A follower has no authoritative table until the owner sends a full publication or
        // answers a query. An empty starting view must not authorize removing retained
        // branch state after a schedule handoff.
        let mut view = BranchTableView::default();
        if let Some(replaced) = replaced {
            // The branches and what they have in motion here outlive the service that followed
            // their partition until now.
            let continued = replaced.view.load();
            for entry in continued.branches.values() {
                for work in entry.works() {
                    work.succeed(DecidingView(replaced.generation), DecidingView(generation));
                }
            }
            view = continued.awaiting_its_table();
        }
        let mut service = Self {
            subject,
            scheduled_owner,
            partitioning,
            generation,
            claims: Mutex::new(()),
            owner: Mutex::new(None),
            view: ArcSwap::from(StdArc::new(view)),
            view_updates: ViewUpdates::new(),
            transition,
            clock,
            finished: Arc::new(Notify::new()),
            readers: TableReaders::new(),
            changed: watch::channel(0).0,
            drains: watch::channel(0).0,
            created: watch::channel(0).0,
            maintenance: blocking::Mutex::new(None),
        };
        if let Some(owner) = owner {
            service.replace_view(service.table_of(&owner), &former);
            service.owner = Mutex::new(Some(owner));
        }
        Arc::new(service)
    }

    pub(super) fn changes(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    fn drains(&self) -> watch::Receiver<u64> {
        self.drains.subscribe()
    }

    /// Decide about this view's branches again, after the service that was installed in place of
    /// this one was taken back.
    fn resume(&self) {
        {
            let _updating = self.view_updates.begin();
            let deciding = DecidingView(self.generation);
            for entry in self.view.load().branches.values() {
                let released = entry
                    .decision()
                    .is_some_and(|decision| decision.standing == BranchTableStanding::Released);
                if released {
                    // The partition that claimed the key decides about its branch.
                    continue;
                }
                for work in entry.works() {
                    work.take_over(deciding);
                }
                if let BranchViewEntry::Decided { decision, work } = entry
                    && decision.standing == BranchTableStanding::Draining
                {
                    work.decide(deciding, BranchStanding::Draining(self.finished.clone()));
                }
            }
        }
        self.repeat_finished_branches();
    }

    /// Remember that `node` read the owner's table, so that the owner sends it its decisions too. A
    /// node that no part of the graph runs on reads the table for a session's rows alone, and has to
    /// hear when their branch is removed.
    fn note_reader(&self, node: &ClusterNodeName) {
        self.readers.note(node);
    }

    fn counts<'a>(&'a self, former: &'a FormerViews) -> ViewCounts<'a> {
        ViewCounts {
            deciding: DecidingView(self.generation),
            clock: &self.clock,
            former,
        }
    }

    /// Tell the counts what the partition decided, then let readers load the changed view. The
    /// caller holds the update of the view.
    fn store_view(&self, changed: ChangedView) {
        let ChangedView { view, decisions } = changed;
        let deciding = DecidingView(self.generation);
        for decision in decisions {
            match decision {
                CountDecision::Entered(work) => work.take_over(deciding),
                CountDecision::Lives(work) => work.decide(deciding, BranchStanding::Living),
                CountDecision::Drains(work) => {
                    work.decide(deciding, BranchStanding::Draining(self.finished.clone()))
                }
                CountDecision::Removed(work) => work.decide(deciding, BranchStanding::Removed),
            }
        }
        self.view.store(StdArc::new(view));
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
    pub(super) fn publish(
        &self,
        publication: &BranchTablePublication,
        former: &FormerViews,
    ) -> bool {
        if publication.subject != self.subject {
            return false;
        }
        {
            let _updating = self.view_updates.begin();
            let current = self.view.load_full();
            // A change cannot repair the table of a previous owner, or stand in for a table that
            // has not arrived. The owner sends the complete table then.
            if current.owner.as_ref() != Some(&self.scheduled_owner) {
                return false;
            }
            let Some(changed) = current.apply(publication, &self.counts(former)) else {
                return false;
            };
            self.store_view(changed);
        }
        // Only a removal or a release can make a follower's retained handle stale. A create
        // already answers its waiting entry point; waking every follower to scan all its handles
        // would make admitting many distinct keys quadratic.
        if publication.changes.iter().any(|change| {
            matches!(
                change.kind,
                BranchDecisionKind::Remove | BranchDecisionKind::Release
            )
        }) {
            self.announce_view();
        }
        if publication
            .changes
            .iter()
            .any(|change| change.kind == BranchDecisionKind::Drain)
        {
            self.drains.send_replace(self.view.load().version);
        }
        self.count_created(
            publication
                .changes
                .iter()
                .filter(|change| change.kind == BranchDecisionKind::Create)
                .count(),
        );
        true
    }

    /// Wake whoever retains a branch of this node's view, to look whether the view still names it.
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

    fn replace_view(&self, followed: OwnersTable, former: &FormerViews) {
        {
            let _updating = self.view_updates.begin();
            let current = self.view.load_full();
            let superseded = current.owner.as_ref() == Some(&followed.owner)
                && current.version > followed.table.version;
            if !superseded {
                self.store_view(current.following(&followed, &self.counts(former)));
            }
        }
        self.repeat_finished_branches();
        self.announce_view();
    }

    /// Bring the view of the owner's own node to the owner's table after the view missed a change.
    /// The branches the view did not show until now count as created, as they do when their own
    /// change reaches it.
    fn replace_from_owner(&self, owner: &ParametrizerPartition, former: &FormerViews) {
        let missed = self.view.load_full();
        let created = owner
            .table
            .branches
            .iter()
            .filter(|(key, entry)| {
                missed.entry(key).map(|held| held.incarnation) != Some(entry.incarnation)
            })
            .count();
        self.replace_view(self.table_of(owner), former);
        self.count_created(created);
    }

    fn table_of(&self, owner: &ParametrizerPartition) -> OwnersTable {
        OwnersTable {
            owner: self.scheduled_owner.clone(),
            table: owner.table.clone(),
        }
    }

    /// The count of a branch whose part this node just built or restored. A part can come here
    /// before the partition's table does, and what it holds counts from then on.
    fn work_of_part(&self, key: &BranchKey, incarnation: u64, former: &FormerViews) -> BranchWork {
        if let Some(work) = self.view.load().work(key, incarnation) {
            return work.clone();
        }
        let _updating = self.view_updates.begin();
        let current = self.view.load_full();
        if let Some(work) = current
            .work(key, incarnation)
            .or_else(|| former.work(key, incarnation))
        {
            return work.clone();
        }
        if current.owner.as_ref() == Some(&self.scheduled_owner) {
            // The owner's complete table does not hold this lifetime.
            return BranchWork::removed(
                key.clone(),
                incarnation,
                DecidingView(self.generation),
                self.clock.clone(),
            );
        }
        self.await_branch(&current, key, incarnation)
    }

    /// The count of a branch whose rows overtook the partition's decision to create it, while the
    /// owner of the table that has to name it cannot be reached. `None` when this node knows a
    /// later branch of the key, so that this one is over.
    fn work_ahead_of_the_table(
        &self,
        key: &BranchKey,
        incarnation: u64,
        former: &FormerViews,
    ) -> Option<BranchWork> {
        let _updating = self.view_updates.begin();
        let current = self.view.load_full();
        if let Some(work) = current
            .work(key, incarnation)
            .or_else(|| former.work(key, incarnation))
        {
            return Some(work.clone());
        }
        let is_over = current
            .entry(key)
            .is_some_and(|entry| entry.incarnation > incarnation);
        (!is_over).then(|| self.await_branch(&current, key, incarnation))
    }

    /// Count a branch that `current` does not know. The view keeps the count until the partition's
    /// table says what became of the branch. The caller holds the update of the view.
    fn await_branch(
        &self,
        current: &BranchTableView,
        key: &BranchKey,
        incarnation: u64,
    ) -> BranchWork {
        let work = BranchWork::new(
            key.clone(),
            incarnation,
            DecidingView(self.generation),
            self.clock.clone(),
        );
        let mut works = match current.branches.get(key) {
            Some(entry) => entry.works().to_vec(),
            None => Vec::new(),
        };
        works.push(work.clone());
        let mut view = current.clone();
        view.branches
            .insert(key.clone(), BranchViewEntry::Awaited(works));
        self.view.store(StdArc::new(view));
        work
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
pub(super) enum BranchOwnershipError {
    #[error("the scheduled parametrizer partition is not available")]
    Unavailable,
    #[error("the key does not belong to the scheduled parametrizer partition")]
    WrongPartition,
    #[error("the parametrizer's declared limit does not fit this node")]
    InvalidLimit,
    #[error("the parametrizer's declared TTL is invalid")]
    InvalidTtl,
    #[error("the domain has no clock to count a branch's idle time by")]
    Clock,
    #[error("the partition's lifecycle state cannot be placed")]
    StatePlacement,
    #[error("the partition's lifecycle state cannot be restored")]
    Restore,
    #[error("the partition's lifecycle state cannot be encoded")]
    Encode,
    #[error("the partition's lifecycle state cannot be persisted")]
    Persist,
    #[error("the branch ended before it counted the input it was placed for")]
    Ended,
    #[error("the partition owner cannot be reached")]
    Request,
    #[error("the partition owner refused the request: {0}")]
    Refused(RemoteOperationFailure),
    #[error("the partition owner returned an unexpected answer")]
    UnexpectedAnswer,
    #[error("this node's table of the partition does not name the branch")]
    Unnamed,
}

fn partition_key(subject: &BranchPartitionSubject) -> DomainNodeUnitRef {
    unit_key(&subject.domain, &subject.parametrizer, subject.unit)
}

/// The key under which this node installs the partition `unit` of `parametrizer` in `domain`.
fn unit_key(domain: &DomainName, parametrizer: &ParametrizerName, unit: Unit) -> DomainNodeUnitRef {
    DomainNodeUnitRef::new(
        DomainNodeRef::node_in(
            domain.clone(),
            ModelKind::Parametrizer,
            ModelName::from(parametrizer),
        ),
        unit,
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
        let Some(service) = self.inner.parametrizer_partitions.get(&key) else {
            return Err(Report::new(BranchOwnershipError::Unavailable));
        };
        let _claiming = service.claims.lock().await;
        let guard = service.owner.lock().await;
        let owner = guard
            .as_ref()
            .ok_or_else(|| Report::new(BranchOwnershipError::Unavailable))?;
        owner.registry_checkpoint()
    }

    pub(super) fn branch_partition_changes(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
    ) -> Option<watch::Receiver<u64>> {
        let service =
            self.inner
                .parametrizer_partitions
                .get(&unit_key(domain, parametrizer, unit))?;
        Some(service.changes())
    }

    /// Wakes whoever follows it each time the partition begins to drain branches.
    pub(super) fn branch_partition_drains(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
    ) -> Option<watch::Receiver<u64>> {
        let service =
            self.inner
                .parametrizer_partitions
                .get(&unit_key(domain, parametrizer, unit))?;
        Some(service.drains())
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
        holds: impl Fn(BranchTableEntry) -> bool,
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
        let view = self.owners_view(domain, parametrizer, key)?;
        Ok(view.living(key).map(BranchWork::incarnation))
    }

    /// This node's view of the partition that decides about `key`. A view that is not the table of
    /// the partition's scheduled owner says nothing about a branch.
    fn owners_view(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
    ) -> error_stack::Result<StdArc<BranchTableView>, BranchOwnershipError> {
        let subject = self.branch_partition_subject(domain, parametrizer, key)?;
        self.view_of_partition(&subject)
    }

    /// This node's view of the partition `subject`. A view that is not the table of the partition's
    /// scheduled owner says nothing about a branch.
    fn view_of_partition(
        &self,
        subject: &BranchPartitionSubject,
    ) -> error_stack::Result<StdArc<BranchTableView>, BranchOwnershipError> {
        let service = self.branch_partition_service(subject)?;
        let view = service.view.load_full();
        if view.owner.as_ref() != Some(&service.scheduled_owner) {
            return Err(Report::new(BranchOwnershipError::Unavailable));
        }
        Ok(view)
    }

    /// Count input an entry point accepted for `key`'s living branch. `None` when the partition's
    /// table holds no living branch of the key, which the entry point then has to place.
    ///
    /// The entry point counts its input before it reports it, so once the partition's owner has
    /// recorded the report, no scan can find the branch drained while the input is in motion.
    pub(super) fn count_entrypoint_input(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
    ) -> error_stack::Result<Option<BranchHold>, BranchOwnershipError> {
        let subject = self.branch_partition_subject(domain, parametrizer, key)?;
        self.count_input_in_partition(&subject, key)
    }

    /// Count input for `key`'s living branch, as [`Self::count_entrypoint_input`] does, by this
    /// node's own table alone: for a route that is ending and waits for no owner any more.
    ///
    /// A key whose branch drains or was removed needs a new branch, which only the owner can place.
    pub(super) fn count_input_of_ending_route(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
    ) -> error_stack::Result<BranchHold, BranchOwnershipError> {
        let subject = self.named_partition_subject(domain, parametrizer, key)?;
        match self.count_input_in_partition(&subject, key)? {
            Some(hold) => Ok(hold),
            None => Err(Report::new(BranchOwnershipError::Unnamed)),
        }
    }

    /// Count input for the branch of `key` that lives in the partition `subject`, if one does.
    fn count_input_in_partition(
        &self,
        subject: &BranchPartitionSubject,
        key: &BranchKey,
    ) -> error_stack::Result<Option<BranchHold>, BranchOwnershipError> {
        let view = self.view_of_partition(subject)?;
        let Some(branch) = view.living(key) else {
            return Ok(None);
        };
        if let Some(hold) = branch.start(WorkOrigin::Accepted) {
            return Ok(Some(hold));
        }
        // The partition ended the branch after this view was loaded. The view with that decision can
        // name the key's next branch already, and a key with a living branch needs no place from the
        // owner.
        self.branch_partition_service(subject)?
            .view_updates
            .wait_out();
        let view = self.view_of_partition(subject)?;
        let Some(branch) = view.living(key) else {
            return Ok(None);
        };
        Ok(branch.start(WorkOrigin::Accepted))
    }

    /// Wait until `key`'s branch, if it drains, is removed or lives again. A draining branch takes
    /// nothing new, so until then the partition's owner has no place for the key's next record.
    async fn wait_for_draining_branch(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
    ) {
        let Ok(subject) = self.branch_partition_subject(domain, parametrizer, key) else {
            return;
        };
        let Ok(service) = self.branch_partition_service(&subject) else {
            return;
        };
        let draining = service.view.load().draining(key).cloned();
        let Some(branch) = draining else {
            return;
        };
        nervix_primitives::select! {
            () = branch.ends() => {},
            () = branch.lives() => {},
        }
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
        let view = self.owners_view(domain, parametrizer, key)?;
        Ok(view.entry(key).map(|entry| entry.incarnation))
    }

    /// The incarnation that a unit in `transition` finds for `key`, a key of its own partition, in
    /// that partition's table of the epoch the unit runs in, draining or not, as
    /// [`Self::followed_branch_incarnation`] reads the table entry points route by.
    ///
    /// An activation starts the unit before it publishes the revision that entry points route by.
    /// Until then the table they route by is still the previous epoch's, where the key can belong
    /// to another partition.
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
        let view = self.view_of_partition(&subject)?;
        Ok(view.entry(key).map(|entry| entry.incarnation))
    }

    /// The lifetime of `key`'s branch as this node's own table names it, draining or not, for a
    /// unit that is ending and waits for no owner any more. A draining branch still delivers what
    /// it has in motion, so the unit takes what reaches it of that branch.
    pub(super) fn named_branch_incarnation(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
    ) -> error_stack::Result<u64, BranchOwnershipError> {
        let subject = self.named_partition_subject(domain, parametrizer, key)?;
        let view = self.view_of_partition(&subject)?;
        match view.entry(key) {
            Some(entry) => Ok(entry.incarnation),
            None => Err(Report::new(BranchOwnershipError::Unnamed)),
        }
    }

    /// The partition that holds `key`, for a task that is ending and for a part of a branch as it is
    /// built.
    ///
    /// A teardown removes the domain's plan, which tells what partition holds a key, before it ends
    /// the domain's tasks, and an activation installs the plan only after it started the units, which
    /// restore their branches meanwhile. The partitions are installed before those tasks begin and
    /// until they have ended, so without the plan the layout they were installed with tells it.
    fn named_partition_subject(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
    ) -> error_stack::Result<BranchPartitionSubject, BranchOwnershipError> {
        self.branch_partition_subject(domain, parametrizer, key)
            .or_else(|_| self.installed_partition_subject(domain, parametrizer, key))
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

    /// The views in which this node can have counted a branch before its key came to `service`'s
    /// partition.
    fn former_views(&self, service: &ParametrizerPartitionService) -> FormerViews {
        self.views_before(&service.subject, service.transition.as_ref())
    }

    /// The views in which this node can have counted a branch before its key came to the partition
    /// `subject`. Only a change of the partition count, `transition`, moves a key.
    fn views_before(
        &self,
        subject: &BranchPartitionSubject,
        transition: Option<&UnitPartitionTransition>,
    ) -> FormerViews {
        let Some(transition) = transition else {
            return FormerViews::default();
        };
        let own = partition_key(subject);
        let mut views = Vec::new();
        for unit in transition.previous.units() {
            if unit == subject.unit {
                continue;
            }
            // Whichever epoch is installed for the unit holds the counts of the ones before it.
            let unit = DomainNodeUnitRef::new(own.entity.clone(), unit);
            if let Some(former) = self.inner.parametrizer_partitions.get(&unit) {
                views.push(former.view.load_full());
            }
        }
        for ((unit, _), former) in self.inner.previous_parametrizer_partitions.all().iter() {
            if *unit == own {
                views.push(former.view.load_full());
            }
        }
        FormerViews::of(views)
    }

    /// The count of what `key`'s branch of `incarnation` has in motion on this node, when this
    /// node knows that lifetime.
    pub(super) fn branch_work(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
        incarnation: u64,
    ) -> Option<BranchWork> {
        let subject = self
            .branch_partition_subject(domain, parametrizer, key)
            .ok()?;
        let service = self.branch_partition_service(&subject).ok()?;
        self.work_in_partition(&service, key, incarnation)
    }

    /// The count of `key`'s branch of `incarnation`, as the view of `service` knows it, or one of
    /// the views the key was in before.
    fn work_in_partition(
        &self,
        service: &ParametrizerPartitionService,
        key: &BranchKey,
        incarnation: u64,
    ) -> Option<BranchWork> {
        if let Some(work) = service.view.load().work(key, incarnation) {
            return Some(work.clone());
        }
        self.former_views(service).work(key, incarnation).cloned()
    }

    /// The count of what `key`'s living branch has in motion on this node, for a part that makes
    /// output of its own in it. `None` while this node knows no living branch of the key.
    pub(super) fn living_branch_work(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
    ) -> Option<BranchWork> {
        let view = self.owners_view(domain, parametrizer, key).ok()?;
        view.living(key).cloned()
    }

    /// The count of a branch whose part this node builds or restores. The part takes it once, when
    /// it is created, whether or not the partition's table has reached this node yet. A branch no
    /// installed partition decides about has none.
    pub(super) fn branch_work_of_part(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
        incarnation: u64,
    ) -> Option<BranchWork> {
        let subject = self
            .named_partition_subject(domain, parametrizer, key)
            .ok()?;
        let service = self.branch_partition_service(&subject).ok()?;
        Some(service.work_of_part(key, incarnation, &self.former_views(&service)))
    }

    /// The count of the branch that rows received from another node belong to: `key`'s branch of
    /// `incarnation`, as the sender knew it. `None` once that lifetime is over.
    ///
    /// The rows name the partition `unit` they are addressed to, so a known branch is found in two
    /// published tables, the installed partitions and the partition's view.
    ///
    /// The first rows of a branch can overtake the partition's decision to create it. The owner's
    /// table is read then, and when the owner cannot be reached the rows count in a branch whose
    /// table entry this node still waits for.
    pub(super) async fn received_branch_work(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
        key: &BranchKey,
        incarnation: u64,
    ) -> Option<BranchWork> {
        let addressed =
            self.inner
                .parametrizer_partitions
                .get(&unit_key(domain, parametrizer, unit));
        if let Some(service) = addressed
            && let Some(work) = self.work_in_partition(&service, key, incarnation)
        {
            return Some(work);
        }
        // The sender can have addressed the rows by a partition count this node has left already,
        // or has yet to install.
        if let Some(work) = self.branch_work(domain, parametrizer, key, incarnation) {
            return Some(work);
        }
        if self
            .refresh_branch_partition_view(domain, parametrizer, key)
            .await
            .is_ok()
        {
            return self.branch_work(domain, parametrizer, key, incarnation);
        }
        let subject = self
            .branch_partition_subject(domain, parametrizer, key)
            .ok()?;
        let service = self.branch_partition_service(&subject).ok()?;
        service.work_ahead_of_the_table(key, incarnation, &self.former_views(&service))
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
        let Some(service) =
            self.inner
                .parametrizer_partitions
                .get(&unit_key(domain, parametrizer, unit))
        else {
            return Err(Report::new(BranchOwnershipError::Unavailable));
        };
        Ok(service)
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
        let key = partition_key(subject);
        if let Some(service) = self.inner.parametrizer_partitions.get(&key)
            && service.subject == *subject
        {
            return Ok(service);
        }
        // During cluster preparation, the previous epoch remains live on peers whose old
        // entry points have not switched yet. Its owner and table remain authoritative for
        // those old requests until activation retires them together.
        let previous = self
            .inner
            .previous_parametrizer_partitions
            .get(&(key, subject.epoch));
        if let Some(service) = previous
            && service.subject == *subject
        {
            return Ok(service);
        }
        Err(Report::new(BranchOwnershipError::Unavailable))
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
        let owner = self.branch_partition_owner(&subject)?;
        let table = self
            .fetch_branch_partition_table(&subject, owner, None)
            .await?;
        service.replace_view(table, &self.former_views(&service));
        Ok(())
    }

    /// Read one immutable owner revision in bounded command replies. If the owner changes its
    /// table between pages, discard the partial result instead of installing a mixed revision.
    async fn fetch_branch_partition_table(
        &self,
        subject: &BranchPartitionSubject,
        owner: ClusterNodeName,
        expected_version: Option<u64>,
    ) -> error_stack::Result<OwnersTable, BranchOwnershipError> {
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
                self.answer_branch_table_page(dispatcher.local_node_id(), request)
                    .result
            } else {
                dispatcher
                    .request(&owner, request)
                    .await
                    .change_context(BranchOwnershipError::Request)?
                    .result
            };
            let answer =
                result.map_err(|failure| Report::new(BranchOwnershipError::Refused(failure)))?;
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
                let table = BranchTable::from_wire(page_version, entries)
                    .ok_or_else(|| Report::new(BranchOwnershipError::UnexpectedAnswer))?;
                return Ok(OwnersTable { owner, table });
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
        } else {
            dispatcher
                .request(&owner, request)
                .await
                .change_context(BranchOwnershipError::Request)?
                .result
        };
        let answer = result.map_err(|failure| Report::new(BranchOwnershipError::Refused(failure)));
        if let (Some(started), Ok(_)) = (place_started, &answer) {
            tracing::debug!(
                owner_local,
                wait_micros = ?started.elapsed().as_micros(),
                "branch place decision answered"
            );
        }
        answer
    }

    /// Place `key`, once a draining branch of it is gone, and count in its branch the input that
    /// waited for the place.
    pub(super) async fn place_entrypoint_input(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
        accepted_at: Timestamp,
        request: u64,
    ) -> error_stack::Result<BranchHold, BranchOwnershipError> {
        self.wait_for_draining_branch(domain, parametrizer, key)
            .await;
        let incarnation = self
            .place_entrypoint_branch(domain, parametrizer, key, accepted_at, request)
            .await?;
        if let Some(branch) = self.branch_work(domain, parametrizer, key, incarnation)
            && let Some(hold) = branch.start(WorkOrigin::Accepted)
        {
            return Ok(hold);
        }
        Err(Report::new(BranchOwnershipError::Ended))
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
        let Some(service) = self.inner.parametrizer_partitions.remove(key) else {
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
            .all()
            .keys()
            .filter(|key| &key.entity.domain == domain)
            .cloned()
            .collect::<Vec<_>>();
        for key in keys {
            self.retire_parametrizer_partition_service(&key, true).await;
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
            .all()
            .keys()
            .filter(|key| &key.entity.domain == domain)
            .cloned()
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
            .all()
            .keys()
            .filter(|(key, _)| domain.is_none_or(|domain| &key.entity.domain == domain))
            .cloned()
            .collect::<Vec<_>>();
        for key in keys {
            if let Some(service) = self.inner.previous_parametrizer_partitions.remove(&key) {
                self.retire_parametrizer_partition_service_handle(service, false)
                    .await;
            }
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "schedule rollback captures installed partition services once"
        )
    )]
    pub(super) fn snapshot_parametrizer_partition_services(
        &self,
        domain: &DomainName,
    ) -> Vec<(DomainNodeUnitRef, Arc<ParametrizerPartitionService>)> {
        self.inner
            .parametrizer_partitions
            .all()
            .iter()
            .filter(|(key, _)| &key.entity.domain == domain)
            .map(|(key, service)| (key.clone(), service.clone()))
            .collect()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "schedule rollback restores installed partition services once"
        )
    )]
    pub(super) async fn restore_parametrizer_partition_services(
        &self,
        domain: &DomainName,
        previous: Vec<(DomainNodeUnitRef, Arc<ParametrizerPartitionService>)>,
    ) {
        self.clear_parametrizer_partitions(domain).await;
        for (key, service) in previous {
            let was_staged = self
                .inner
                .previous_parametrizer_partitions
                .remove(&(key.clone(), service.subject.epoch))
                .is_some();
            if !was_staged && let Some(owner) = service.owner.lock().await.as_ref() {
                self.register_branch_lifecycle_metrics(domain, Some(&owner.subject.parametrizer));
                for entry in owner.registry.snapshot_entries() {
                    self.observe_owned_branch_created(
                        domain,
                        &owner.subject.parametrizer,
                        &entry.key,
                    );
                }
            }
            service.resume();
            let has_owner = match service.owner.lock().await.as_mut() {
                Some(owner) => {
                    // What the nodes said of a draining branch meanwhile found no service.
                    owner.expiry.ask_again();
                    true
                }
                None => false,
            };
            self.inner
                .parametrizer_partitions
                .insert(key, service.clone());
            if service.maintenance.lock().is_none() {
                self.start_parametrizer_partition_tasks(&service, has_owner);
            }
        }
    }

    /// Asks `holder` to forget `key`, which this partition took over from it, and then withdraws
    /// the owner's mark that the holder still has to.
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
    ) -> error_stack::Result<(), PartitionClaimError> {
        let claim = service.claim_from(holder);
        self.request_partition_step(&claim, key, PartitionClaimStep::Forget)
            .await?;
        if let Some(owner) = service.owner.lock().await.as_mut()
            && let Some(entry) = owner.table.branches.get_mut(key)
            && entry.pending_forget == Some(holder)
        {
            entry.pending_forget = None;
        }
        Ok(())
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
            .request_partition_step(&claim, key, PartitionClaimStep::Release)
            .await
            .map_err(failed)?;
        match outcome {
            PartitionClaimOutcome::NotHeld => Ok(None),
            PartitionClaimOutcome::Released(ReleasedKey::Branch(branch))
                if branch.checkpoints.is_empty() =>
            {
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
                | BranchDecisionKind::Release
                | BranchDecisionKind::Drain => {}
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
        service
            .publish_table(owner, change, &self.former_views(service), self)
            .await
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
    ) -> Result<PartitionClaimOutcome, RemoteOperationFailure> {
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
                PartitionClaimStep::Release => PartitionClaimOutcome::NotHeld,
                PartitionClaimStep::Forget => PartitionClaimOutcome::Forgotten,
            });
        };
        let placed_in = transition.unit.current.unit_of(&Some(key.clone())).ok();
        if transition.unit.epoch != subject.epoch || placed_in != Some(subject.claimant) {
            return Err(RemoteOperationFailure::not_ready(failure_subject));
        }
        let _backup_publication = self.backup_publication(&subject.domain);
        let (outcome, change) = match step {
            PartitionClaimStep::Release => owner.release(&key),
            PartitionClaimStep::Forget => (PartitionClaimOutcome::Forgotten, owner.forget(&key)),
        };
        if matches!(step, PartitionClaimStep::Forget) && change.is_some() {
            self.observe_owned_branch_removed(&subject.domain, &partition.parametrizer, &key, None);
        }
        // A released branch is stored even when this release changes nothing, since the one that
        // did may have failed to store it.
        if change.is_some()
            || matches!(outcome, PartitionClaimOutcome::Released(_))
            || !service.claim_steps_are_settled(owner, self)
        {
            self.settle_claim_step(&service, owner, change.as_ref())
                .await?;
        }
        Ok(outcome)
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
mod shuttle_tests;
