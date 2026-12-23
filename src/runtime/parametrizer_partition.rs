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
mod install;
mod installed;
mod lifecycle_offers;
mod maintenance;
mod requests;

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
    BranchOwnershipResponse, BranchPartitionSubject, BranchPlaceMode, BranchReference,
    BranchTableEntryWire, BranchTablePageRequest, BranchTablePublication, BranchTableStanding,
    PartitionClaimOutcome, PartitionClaimStep, PartitionClaimSubject, PoolClass, ReleasedBranch,
    ReleasedKey, RemoteOperationFailure, RemoteOperationSubject, RuntimeStateKind,
};
use nervix_models::{
    ClusterNodeName, DomainName, DomainNodeRef, DomainNodeUnitRef, ModelKind, ModelName, NodeRef,
    ParametrizerName, PartitionEpochNumber, Timestamp, Unit, parse_duration_text,
};
use nervix_primitives::{
    publication::ArcSwap,
    sync::{Arc, Mutex, Notify, StdArc, blocking, watch},
    task::AbortOnDropHandle,
    time::Instant,
};

use super::{
    BranchKey, BranchRegistry, BranchSnapshotEntry, DomainClockLifecycle, NodeSave,
    PersistedRuntimeStateEntry, RelayPartitioning, Runtime,
    branch_work::{BranchHold, BranchStanding, BranchWork, DecidingView, WorkOrigin},
    partition_claims::UnitPartitionTransition,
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

    /// This view after `publication`, or `None` when the publication does not follow from it.
    fn apply(
        &self,
        publication: &BranchTablePublication,
        counts: &ViewCounts<'_>,
    ) -> Option<ChangedView> {
        let mut view = self.clone();
        if publication.version <= self.version {
            return Some(ChangedView {
                view,
                decisions: Vec::new(),
            });
        }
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
        Some(ChangedView { view, decisions })
    }

    /// The view that holds exactly what `followed` does, and keeps this one's counts.
    fn following(&self, followed: &OwnersTable, counts: &ViewCounts<'_>) -> ChangedView {
        let mut view = Self {
            branches: BranchViewMap::default(),
            version: followed.table.version,
            owner: Some(followed.owner.clone()),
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
    pub(super) peers: Vec<ClusterNodeName>,
    /// Which of the branches' nodes this owner asks what they have in motion, and what it knows of
    /// their answers.
    expiry: expiry::BranchExpiry,
    pub(super) last_persisted_lsm: u64,
    pub(super) needs_resync: bool,
    /// A changed share or restored registry needs one capacity pass before its next publication.
    pub(super) limit_needs_trim: bool,
    transition: Option<UnitPartitionTransition>,
    holdings: Option<HoldingsTracker>,
    catalog_done: bool,
}

pub(super) struct PlacedBranch {
    pub(super) incarnation: u64,
    pub(super) publication: Option<BranchTablePublication>,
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

    fn refresh_holdings(&mut self) {
        if let Some(holdings) = self.holdings.as_mut()
            && holdings.retain(|key| self.registry.contains_key(key))
        {
            holdings.publish(0, 0);
        }
    }

    pub(super) fn new(
        subject: BranchPartitionSubject,
        limit: NonZeroUsize,
        ttl: std::time::Duration,
        peers: Vec<ClusterNodeName>,
        registry: BranchRegistry<BranchKey, ()>,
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
            expiry: expiry::BranchExpiry::new(&peers),
            peers,
            last_persisted_lsm: 0,
            needs_resync: false,
            limit_needs_trim: false,
            transition: None,
            holdings: None,
            catalog_done: false,
        }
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

    /// Whether the branch takes one of this partition's places. A draining branch keeps its place
    /// until it is removed, and one released to the partition that claims its key has a place there.
    fn takes_a_place(&self, key: &BranchKey) -> bool {
        self.table
            .branches
            .get(key)
            .is_none_or(|entry| entry.standing != BranchTableStanding::Released)
    }

    /// Give the registry and the table their next revision, for a decision that changes a branch's
    /// standing alone.
    fn next_revision(&mut self) -> u64 {
        let version = self
            .registry
            .version()
            .checked_add(1)
            .verified("a changed branch has room for its next registry revision");
        self.registry.set_version(version);
        self.table.version = version;
        version
    }

    /// Remove only this owner's least recently active branches when a new schedule lowers its
    /// share. A newly placed or claimed branch is protected until its answer is published.
    fn trim_to_limit(&mut self, protected: Option<&BranchKey>) -> Option<BranchTablePublication> {
        self.limit_needs_trim = false;
        let taken_places = self
            .registry
            .branches()
            .filter(|(key, _)| self.takes_a_place(key))
            .count();
        let excess = taken_places.checked_sub(self.limit.get())?;
        if excess == 0 {
            return None;
        }
        let table = &self.table;
        let removed = self.registry.evict_lru_matching(excess, |key| {
            table
                .branches
                .get(key)
                .is_none_or(|entry| entry.standing != BranchTableStanding::Released)
                && protected.is_none_or(|protected| protected != key)
        });
        assert_eq!(
            removed.len(),
            excess,
            "a nonzero share leaves enough unprotected branches to retire"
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
        self.table.version = self.registry.version();
        Some(BranchTablePublication {
            subject: self.subject.clone(),
            version: self.table.version,
            changes,
        })
    }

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
        if let Some(holdings) = self.holdings.as_mut()
            && holdings.needs_confirmation(&Some(key.clone()))
        {
            // A key that stayed on this unit is no longer pending once current-epoch
            // input has confirmed where the external publisher places it.
            holdings.confirmed_here(&Some(key.clone()));
            holdings.publish(0, 0);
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
                    self.registry
                        .branches()
                        .filter(|(candidate, _)| self.takes_a_place(candidate))
                        .count(),
                    self.limit,
                    self.registry
                        .branches()
                        .find(|(candidate, _)| self.takes_a_place(candidate))
                        .map(|(key, _)| key),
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
                    self.table.version = self.registry.version();
                    BranchTablePublication {
                        subject: self.subject.clone(),
                        version: self.table.version,
                        changes: vec![BranchDecisionChange {
                            key: BranchKey::to_remote_key(&Some(key.clone())),
                            incarnation,
                            kind: BranchDecisionKind::Keep,
                        }],
                    }
                });
                PlacedBranch {
                    incarnation,
                    publication,
                }
            }
            BranchPlacementDecision::Create { retire } => {
                let mut changes = Vec::new();
                if let Some(retired) = retire {
                    let incarnation = self.registry.incarnation_of(&retired).verified(
                        "the decision selected this partition registry's least recent branch",
                    );
                    self.registry.remove(&retired);
                    self.refresh_holdings();
                    self.table.branches.remove(&retired);
                    changes.push(BranchDecisionChange {
                        key: BranchKey::to_remote_key(&Some(retired)),
                        incarnation,
                        kind: BranchDecisionKind::Remove,
                    });
                }
                self.registry.insert_changed(key.clone(), accepted_at, ());
                let incarnation = self
                    .registry
                    .incarnation_of(&key)
                    .verified("the branch was inserted into this registry");
                self.table
                    .branches
                    .insert(key.clone(), BranchTableEntry::living(incarnation));
                self.table.version = self.registry.version();
                changes.push(BranchDecisionChange {
                    key: BranchKey::to_remote_key(&Some(key)),
                    incarnation,
                    kind: BranchDecisionKind::Create,
                });
                PlacedBranch {
                    incarnation,
                    publication: Some(BranchTablePublication {
                        subject: self.subject.clone(),
                        version: self.table.version,
                        changes,
                    }),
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
        let taken_places = self
            .registry
            .branches()
            .filter(|(candidate, _)| self.takes_a_place(candidate))
            .count();
        let retire = (taken_places >= self.limit.get())
            .then(|| {
                self.registry
                    .branches()
                    .find(|(candidate, _)| self.takes_a_place(candidate))
                    .map(|(candidate, _)| candidate.clone())
            })
            .flatten();
        let mut changes = Vec::new();
        if let Some(retired) = retire {
            let old_incarnation = self
                .registry
                .incarnation_of(&retired)
                .verified("the retirement candidate came from this registry");
            self.registry.remove(&retired);
            self.table.branches.remove(&retired);
            changes.push(BranchDecisionChange {
                key: BranchKey::to_remote_key(&Some(retired)),
                incarnation: old_incarnation,
                kind: BranchDecisionKind::Remove,
            });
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
        self.table.version = self.registry.version();
        if let Some(holdings) = self.holdings.as_mut() {
            holdings.claimed_one();
            holdings.publish(0, 0);
        }
        changes.push(BranchDecisionChange {
            key: BranchKey::to_remote_key(&Some(key.clone())),
            incarnation,
            kind: BranchDecisionKind::Create,
        });
        let publication = BranchTablePublication {
            subject: self.subject.clone(),
            version: self.table.version,
            changes,
        };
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
        if let Some(holdings) = self.holdings.as_mut()
            && holdings.needs_confirmation(&Some(key.clone()))
        {
            // Existing keys use activity reports instead of Place. Their current-epoch
            // input also confirms an inherited key that stayed on this unit.
            holdings.confirmed_here(&Some(key.clone()));
            holdings.publish(0, 0);
        }
        let publication = origin_changed.then(|| {
            self.table.version = self.registry.version();
            BranchTablePublication {
                subject: self.subject.clone(),
                version: self.table.version,
                changes: vec![BranchDecisionChange {
                    key: BranchKey::to_remote_key(&Some(key.clone())),
                    incarnation,
                    kind: BranchDecisionKind::Keep,
                }],
            }
        });
        (true, publication)
    }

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
        // The claimant counts the branch's idle time on. It takes over a draining branch as a
        // living one, whose `TTL` has passed.
        let outcome = PartitionClaimOutcome::Released(ReleasedKey::Branch(ReleasedBranch {
            incarnation,
            last_activity: idle_since,
            checkpoints: Vec::new(),
        }));
        let released = self
            .table
            .branches
            .get(key)
            .is_some_and(|entry| entry.standing == BranchTableStanding::Released);
        if decide_branch_lifetime(true, released, BranchLifetimeIntent::ReleaseForClaim)
            == BranchLifetimeDecision::Keep
        {
            return (outcome, None);
        }
        if let Some(table_entry) = self.table.branches.get_mut(key) {
            table_entry.standing = BranchTableStanding::Released;
        }
        let version = self.next_revision();
        (
            outcome,
            Some(BranchTablePublication {
                subject: self.subject.clone(),
                version,
                changes: vec![BranchDecisionChange {
                    key: BranchKey::to_remote_key(&Some(key.clone())),
                    incarnation,
                    kind: BranchDecisionKind::Release,
                }],
            }),
        )
    }

    fn forget(&mut self, key: &BranchKey) -> Option<BranchTablePublication> {
        let incarnation = self.registry.incarnation_of(key);
        if decide_branch_lifetime(
            incarnation.is_some(),
            self.table
                .branches
                .get(key)
                .is_some_and(|entry| entry.standing == BranchTableStanding::Released),
            BranchLifetimeIntent::ForgetAfterClaim,
        ) != BranchLifetimeDecision::Remove
        {
            return None;
        }
        let incarnation = incarnation.verified("the removal decision found this branch");
        self.registry.remove(key);
        self.refresh_holdings();
        self.table.branches.remove(key);
        self.table.version = self.registry.version();
        Some(BranchTablePublication {
            subject: self.subject.clone(),
            version: self.table.version,
            changes: vec![BranchDecisionChange {
                key: BranchKey::to_remote_key(&Some(key.clone())),
                incarnation,
                kind: BranchDecisionKind::Remove,
            }],
        })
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
            service.replace_from_owner(&owner, &former);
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
            self.changed.send_replace(self.view.load().version);
        }
        if publication
            .changes
            .iter()
            .any(|change| change.kind == BranchDecisionKind::Drain)
        {
            self.drains.send_replace(self.view.load().version);
        }
        // A replica of the partition continues a branch only once the registry it holds names the
        // branch, so the owner offers its registry as branches are created.
        let creates: u64 = publication
            .changes
            .iter()
            .filter(|change| change.kind == BranchDecisionKind::Create)
            .count()
            .arch_into();
        if creates > 0 {
            self.created.send_modify(|created| {
                *created = created
                    .checked_add(creates)
                    .assured("a partition creates fewer than 2^64 branches");
            });
        }
        true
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
        self.changed.send_replace(self.view.load().version);
    }

    /// Refresh the owner's local followers from its persisted full table after a missed change.
    fn replace_from_owner(&self, owner: &ParametrizerPartition, former: &FormerViews) {
        let followed = {
            let view = self.view.load();
            view.owner.as_ref() == Some(&self.scheduled_owner)
                && view.version == owner.table.version
        };
        if followed {
            // The view heard every change of the table, which this node alone makes.
            self.changed.send_replace(owner.table.version);
            return;
        }
        self.replace_view(
            OwnersTable {
                owner: self.scheduled_owner.clone(),
                table: owner.table.clone(),
            },
            former,
        );
    }

    /// A full table from the currently scheduled owner supersedes the old owner's revision.
    /// A promoted replica can resume from a lower durable revision than a follower last saw.
    fn replace_view_after_handoff(&self, followed: OwnersTable, former: &FormerViews) {
        let version = followed.table.version;
        {
            let _updating = self.view_updates.begin();
            let current = self.view.load_full();
            self.store_view(current.following(&followed, &self.counts(former)));
        }
        self.repeat_finished_branches();
        self.changed.send_replace(version);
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
        let guard = service.owner.lock().await;
        let owner = guard
            .as_ref()
            .ok_or_else(|| Report::new(BranchOwnershipError::Unavailable))?;
        let entries = owner
            .registry
            .snapshot_entries()
            .into_iter()
            .map(|entry| BranchSnapshotEntry {
                key: Some(entry.key),
                last_ingestion: entry.last_ingestion,
                incarnation: entry.incarnation,
            })
            .collect::<Vec<_>>();
        let payload = super::branch_lru_state::encode_branch_lru_snapshot(&entries)
            .change_context(BranchOwnershipError::Encode)?;
        let lineage = match self.inner.checkpoint_lineages.get(&key) {
            Some(lineage) => lineage.current(),
            None => nervix_models::CheckpointLineage::new(0),
        };
        Ok(PersistedRuntimeStateEntry {
            lineage,
            lsm: owner.registry.version(),
            payload,
        })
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
        let view = self.view_of_partition(&subject)?;
        let Some(branch) = view.living(key) else {
            return Ok(None);
        };
        if let Some(hold) = branch.start(WorkOrigin::Accepted) {
            return Ok(Some(hold));
        }
        // The partition ended the branch after this view was loaded. The view with that decision can
        // name the key's next branch already, and a key with a living branch needs no place from the
        // owner.
        self.branch_partition_service(&subject)?
            .view_updates
            .wait_out();
        let view = self.view_of_partition(&subject)?;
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

    /// Apply the owner's publication to this node's view of the partition.
    fn follow_publication(
        &self,
        service: &ParametrizerPartitionService,
        publication: &BranchTablePublication,
    ) -> bool {
        service.publish(publication, &self.former_views(service))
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
            .branch_partition_subject(domain, parametrizer, key)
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
        let Some(service) =
            self.inner
                .parametrizer_partitions
                .get(&unit_key(domain, parametrizer, unit))
        else {
            return Err(Report::new(BranchOwnershipError::Unavailable));
        };
        let view = service.view.load_full();
        if view.owner.as_ref() != Some(&service.scheduled_owner) {
            return Err(Report::new(BranchOwnershipError::Unavailable));
        }
        Ok(view)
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

    pub(super) async fn withdraw_entrypoint_branch(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
        request: u64,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        let subject = self.branch_partition_subject(domain, parametrizer, key)?;
        let source = self
            .inner
            .remote_dispatcher
            .load_full()
            .ok_or_else(|| Report::new(BranchOwnershipError::Unavailable))?
            .local_node_id()
            .clone();
        let answer = self
            .send_branch_ownership_request(
                &subject,
                BranchOwnershipRequest::Withdraw {
                    subject: subject.clone(),
                    source,
                    request,
                },
            )
            .await?;
        if matches!(answer, BranchOwnershipAnswer::Withdrawn) {
            Ok(())
        } else {
            Err(Report::new(BranchOwnershipError::UnexpectedAnswer))
        }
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

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "repartition forgets a moved key after its new owner persists it"
        )
    )]
    async fn forget_claimed_partition_key(
        &self,
        owner: &ParametrizerPartition,
        key: &BranchKey,
        holder: Unit,
    ) -> error_stack::Result<(), super::partition_claims::PartitionClaimError> {
        let claim = PartitionClaimSubject {
            domain: owner.subject.domain.clone(),
            entity: NodeRef::new(
                ModelKind::Parametrizer,
                ModelName::from(&owner.subject.parametrizer),
            ),
            epoch: owner.subject.epoch,
            holder,
            claimant: owner.subject.unit,
        };
        self.request_partition_step(&claim, key, PartitionClaimStep::Forget)
            .await?;
        Ok(())
    }

    /// A new key waits for its previous partition before the owner may create a new lifetime.
    /// A claimed key keeps its original incarnation and activity order.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a moved key is claimed once per repartition epoch"
        )
    )]
    async fn claim_partition_key(
        &self,
        service: &Arc<ParametrizerPartitionService>,
        owner: &mut ParametrizerPartition,
        key: &BranchKey,
    ) -> Result<(), RemoteOperationFailure> {
        let Some(transition) = owner.transition.clone() else {
            return Ok(());
        };
        if !transition.may_lie_elsewhere(&Some(key.clone())) {
            return Ok(());
        }
        let entity = NodeRef::new(
            ModelKind::Parametrizer,
            ModelName::from(&owner.subject.parametrizer),
        );
        let holder = if transition.needs_key_lookup() {
            self.locate_partition_key(&owner.subject.domain, &entity, &transition, key)
                .await
                .map_err(|error| {
                    RemoteOperationFailure::failed(
                        subject_failure(&owner.subject),
                        format!("{error:#}"),
                    )
                })?
        } else {
            transition.previous.unit_of(&Some(key.clone())).ok()
        };
        let Some(holder) = holder.filter(|holder| *holder != owner.subject.unit) else {
            return Ok(());
        };
        if self
            .partition_unit_owner(&owner.subject.domain, &entity, holder)
            .is_err()
        {
            // A stopped domain can restart with fewer partitions. Its old units were
            // retired at STOP, so there is no live branch to claim from them.
            return Ok(());
        }
        let claim = PartitionClaimSubject {
            domain: owner.subject.domain.clone(),
            entity,
            epoch: owner.subject.epoch,
            holder,
            claimant: owner.subject.unit,
        };
        let outcome = self
            .request_partition_step(&claim, key, PartitionClaimStep::Release)
            .await
            .map_err(|error| {
                RemoteOperationFailure::failed(
                    subject_failure(&owner.subject),
                    format!("{error:#}"),
                )
            })?;
        let PartitionClaimOutcome::Released(ReleasedKey::Branch(released)) = outcome else {
            return match outcome {
                PartitionClaimOutcome::NotHeld => Ok(()),
                _ => Err(RemoteOperationFailure::rejected(subject_failure(
                    &owner.subject,
                ))),
            };
        };
        if !released.checkpoints.is_empty() {
            return Err(RemoteOperationFailure::rejected(subject_failure(
                &owner.subject,
            )));
        }
        let publication = owner.admit_claimed(
            key.clone(),
            released.last_activity,
            released.incarnation,
            holder,
        );
        self.persist_partition_registry(owner).map_err(|error| {
            RemoteOperationFailure::failed(subject_failure(&owner.subject), format!("{error:#}"))
        })?;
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
        self.follow_publication(service, &publication);
        if owner.needs_resync {
            service.replace_from_owner(owner, &self.former_views(service));
            self.send_partition_table_snapshot(owner).await?;
            owner.needs_resync = false;
        } else if let Err(error) = self.send_partition_publication(owner, publication).await {
            owner.needs_resync = true;
            return Err(error);
        }
        if self
            .forget_claimed_partition_key(owner, key, holder)
            .await
            .is_ok()
            && let Some(entry) = owner.table.branches.get_mut(key)
        {
            entry.pending_forget = None;
        }
        Ok(())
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
        let valid = owner.subject == partition
            && owner.transition.as_ref().is_some_and(|transition| {
                transition.epoch == subject.epoch
                    && transition.current.unit_of(&Some(key.clone())).ok() == Some(subject.claimant)
                    && subject.holder != subject.claimant
            });
        if !valid {
            return Err(RemoteOperationFailure::not_ready(failure_subject));
        }
        let _backup_publication = self.backup_publication(&subject.domain);
        let (outcome, publication) = match step {
            PartitionClaimStep::Release => owner.release(&key),
            PartitionClaimStep::Forget => (PartitionClaimOutcome::Forgotten, owner.forget(&key)),
        };
        let changed = publication.is_some();
        if matches!(outcome, PartitionClaimOutcome::Released(_)) || changed {
            self.persist_partition_registry(owner).map_err(|error| {
                RemoteOperationFailure::failed(
                    RemoteOperationSubject::Entity {
                        domain: subject.domain.clone(),
                        entity: subject.entity.clone(),
                    },
                    format!("{error:#}"),
                )
            })?;
        }
        if let Some(publication) = publication {
            self.follow_publication(&service, &publication);
            if !owner.needs_resync
                && let Err(error) = self.send_partition_publication(owner, publication).await
            {
                owner.needs_resync = true;
                return Err(error);
            }
        }
        if owner.needs_resync {
            self.send_partition_table_snapshot(owner).await?;
            owner.needs_resync = false;
        }
        if matches!(step, PartitionClaimStep::Forget) && changed {
            self.observe_owned_branch_removed(&subject.domain, &partition.parametrizer, &key, None);
        }
        Ok(outcome)
    }

    fn persist_partition_registry(
        &self,
        owner: &mut ParametrizerPartition,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        let lsm = owner.registry.version();
        if lsm <= owner.last_persisted_lsm {
            return Ok(());
        }
        let placement = self
            .state_placement_for_unit(
                &owner.subject.domain,
                RuntimeStateKind::BranchLru,
                ModelKind::Parametrizer,
                ModelName::from(&owner.subject.parametrizer),
                owner.subject.unit,
                None,
            )
            .change_context(BranchOwnershipError::StatePlacement)?;
        let entries = owner
            .registry
            .snapshot_entries()
            .into_iter()
            .map(|entry| BranchSnapshotEntry {
                key: Some(entry.key),
                last_ingestion: entry.last_ingestion,
                incarnation: entry.incarnation,
            })
            .collect::<Vec<_>>();
        let payload = super::branch_lru_state::encode_branch_lru_snapshot(&entries)
            .change_context(BranchOwnershipError::Encode)?;
        let lineage = placement.checkpoint_lineage.current();
        self.persist_branch_lru_snapshot(
            placement,
            PersistedRuntimeStateEntry {
                lineage,
                lsm,
                payload,
            },
        )
        .change_context(BranchOwnershipError::Persist)?;
        owner.last_persisted_lsm = lsm;
        Ok(())
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "one changed branch-table revision is published to its scheduled peers"
        )
    )]
    async fn send_partition_publication(
        &self,
        owner: &ParametrizerPartition,
        publication: BranchTablePublication,
    ) -> Result<(), RemoteOperationFailure> {
        let dispatcher =
            self.inner.remote_dispatcher.load_full().ok_or_else(|| {
                RemoteOperationFailure::not_ready(subject_failure(&owner.subject))
            })?;
        let live = dispatcher
            .cluster
            .live_node_ids()
            .await
            .into_iter()
            .collect::<BTreeSet<_>>();
        // A scheduled peer that has left cannot acknowledge this transition. Its replacement
        // installs a full table on the next schedule revision before following branch work.
        for peer in owner.peers.iter().filter(|peer| live.contains(*peer)) {
            let response = dispatcher
                .request(peer, BranchOwnershipRequest::Publish(publication.clone()))
                .await
                .map_err(|error| {
                    RemoteOperationFailure::failed(
                        subject_failure(&owner.subject),
                        format!("{error:#}"),
                    )
                })?;
            let BranchOwnershipAnswer::Published { version } = response.result? else {
                return Err(RemoteOperationFailure::failed(
                    subject_failure(&owner.subject),
                    "a follower returned the wrong publication answer",
                ));
            };
            if version != publication.version {
                return Err(RemoteOperationFailure::failed(
                    subject_failure(&owner.subject),
                    "a follower acknowledged another publication revision",
                ));
            }
        }
        Ok(())
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "one owner handoff or missed revision resynchronizes scheduled peers"
        )
    )]
    async fn send_partition_table_snapshot(
        &self,
        owner: &ParametrizerPartition,
    ) -> Result<(), RemoteOperationFailure> {
        let dispatcher =
            self.inner.remote_dispatcher.load_full().ok_or_else(|| {
                RemoteOperationFailure::not_ready(subject_failure(&owner.subject))
            })?;
        let live = dispatcher
            .cluster
            .live_node_ids()
            .await
            .into_iter()
            .collect::<BTreeSet<_>>();
        for peer in owner.peers.iter().filter(|peer| live.contains(*peer)) {
            let response = dispatcher
                .request(
                    peer,
                    BranchOwnershipRequest::ReplaceTable {
                        subject: owner.subject.clone(),
                        version: owner.table.version,
                    },
                )
                .await
                .map_err(|error| {
                    RemoteOperationFailure::failed(
                        subject_failure(&owner.subject),
                        format!("{error:#}"),
                    )
                })?;
            let BranchOwnershipAnswer::Published { version } = response.result? else {
                return Err(RemoteOperationFailure::failed(
                    subject_failure(&owner.subject),
                    "a follower returned the wrong table answer",
                ));
            };
            if version != owner.table.version {
                return Err(RemoteOperationFailure::failed(
                    subject_failure(&owner.subject),
                    "a follower acknowledged another table revision",
                ));
            }
        }
        Ok(())
    }
}

/// A partition table a test controls: the service this node keeps for one partition, either a
/// follower's with the scheduled owner's complete table already in its view, or the owner's own.
#[cfg(test)]
pub(super) struct TestBranchPartition {
    pub(super) service: Arc<ParametrizerPartitionService>,
}

#[cfg(test)]
impl TestBranchPartition {
    /// Applies the owner's next decisions about `changes`, as one publication of version
    /// `version`, the way a publication from the owner reaches this node.
    pub(super) fn publish(
        &self,
        version: u64,
        changes: impl IntoIterator<Item = (BranchKey, u64, BranchDecisionKind)>,
    ) {
        let publication = BranchTablePublication {
            subject: self.service.subject.clone(),
            version,
            changes: changes
                .into_iter()
                .map(|(key, incarnation, kind)| BranchDecisionChange {
                    key: BranchKey::to_remote_key(&Some(key)),
                    incarnation,
                    kind,
                })
                .collect(),
        };
        assert!(
            self.service.publish(&publication, &FormerViews::default()),
            "the test publication applies to the table it follows"
        );
    }

    /// Replaces this node's view with the owner's complete table holding `branches` at
    /// `version`, the way a follower installs the owner's table after it joins.
    pub(super) fn replace(
        &self,
        version: u64,
        branches: impl IntoIterator<Item = (BranchKey, u64)>,
    ) {
        self.service.replace_view(
            OwnersTable {
                owner: self.service.scheduled_owner.clone(),
                table: test_table(version, branches),
            },
            &FormerViews::default(),
        );
    }

    /// Places `key` in the partition this node owns, as its owner does for a first record of the
    /// key accepted at `at`, and publishes the decision to this node's view. Returns the branch's
    /// incarnation.
    pub(super) async fn place(&self, key: &BranchKey, at: Timestamp) -> u64 {
        let mut guard = self.service.owner.lock().await;
        let owner = guard
            .as_mut()
            .expect("the test partition is owned by this node");
        let placed = owner.place(key.clone(), at);
        if let Some(publication) = &placed.publication {
            assert!(
                self.service.publish(publication, &FormerViews::default()),
                "the owner's decision applies to the table it publishes"
            );
        }
        placed.incarnation
    }
}

#[cfg(test)]
fn test_table(version: u64, branches: impl IntoIterator<Item = (BranchKey, u64)>) -> BranchTable {
    BranchTable::from_wire(
        version,
        branches
            .into_iter()
            .map(|(key, incarnation)| BranchTableEntryWire {
                key: BranchKey::to_remote_key(&Some(key)),
                incarnation,
                standing: BranchTableStanding::Living,
            })
            .collect(),
    )
    .expect("the test table holds valid keys")
}

#[cfg(test)]
impl BranchTableView {
    /// The view of a node that follows `owner`'s table of `entries`, at version 1.
    pub(super) fn of_test_table(
        owner: ClusterNodeName,
        entries: Vec<BranchTableEntryWire>,
    ) -> Self {
        let table = BranchTable::from_wire(1, entries).expect("the test table holds valid keys");
        let former = FormerViews::default();
        let clock = DomainClockLifecycle::new(
            DomainName::parse("default").expect("the test domain has a valid name"),
        );
        let counts = ViewCounts {
            deciding: DecidingView(1),
            clock: &clock,
            former: &former,
        };
        Self::default()
            .following(&OwnersTable { owner, table }, &counts)
            .view
    }
}

#[cfg(test)]
impl Runtime {
    /// The clock of `domain`, or one that nobody installs when the test's runtime does not run the
    /// domain.
    fn test_partition_clock(&self, domain: &DomainName) -> DomainClockLifecycle {
        self.domain_clock_lifecycle(domain)
            .unwrap_or_else(|_| DomainClockLifecycle::new(domain.clone()))
    }

    /// Installs the service of `parametrizer`'s partition `unit` in `domain` on this node, with
    /// the complete table of `owner` holding `branches` at version 1, for a follower test.
    pub(super) fn install_test_branch_partition(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
        owner: ClusterNodeName,
        branches: impl IntoIterator<Item = (BranchKey, u64)>,
    ) -> TestBranchPartition {
        let partition =
            self.install_test_branch_partition_without_table(domain, parametrizer, unit, owner);
        partition.replace(1, branches);
        partition
    }

    /// Installs the service of `parametrizer`'s partition `unit` in `domain` as this node, `owner`,
    /// owns it, with an empty registry of up to 64 branches, for a test whose units follow a
    /// partition this node decides.
    pub(super) fn install_test_owned_branch_partition(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
        owner: ClusterNodeName,
    ) -> TestBranchPartition {
        let subject = BranchPartitionSubject {
            domain: domain.clone(),
            parametrizer: parametrizer.clone(),
            unit,
            epoch: PartitionEpochNumber::FIRST,
        };
        let registry = ParametrizerPartition::new(
            subject.clone(),
            NonZeroUsize::new(64).expect("64 is positive"),
            std::time::Duration::from_secs(3600),
            Vec::new(),
            BranchRegistry::new(),
        );
        let service = ParametrizerPartitionService::new(
            subject.clone(),
            Some(registry),
            owner,
            RelayPartitioning::Whole,
            1,
            self.test_partition_clock(domain),
            ServiceOrigin::default(),
        );
        self.inner
            .parametrizer_partitions
            .insert(partition_key(&subject), service.clone());
        TestBranchPartition { service }
    }

    /// Installs the service of `parametrizer`'s partition `unit` in `domain` on this node before
    /// any table of `owner` has reached it, as a follower node holds it until the owner's first
    /// complete publication arrives.
    pub(super) fn install_test_branch_partition_without_table(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
        owner: ClusterNodeName,
    ) -> TestBranchPartition {
        self.install_test_branch_partition_of_epoch(
            domain,
            parametrizer,
            unit,
            PartitionEpochNumber::FIRST,
            owner,
        )
    }

    /// The same for the partition `unit` of the count that `epoch` began, as a node holds it once
    /// the parametrizer's partition count changed.
    pub(super) fn install_test_branch_partition_of_epoch(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
        epoch: PartitionEpochNumber,
        owner: ClusterNodeName,
    ) -> TestBranchPartition {
        let subject = BranchPartitionSubject {
            domain: domain.clone(),
            parametrizer: parametrizer.clone(),
            unit,
            epoch,
        };
        let service = ParametrizerPartitionService::new(
            subject.clone(),
            None,
            owner,
            RelayPartitioning::Whole,
            1,
            self.test_partition_clock(domain),
            ServiceOrigin::default(),
        );
        self.inner
            .parametrizer_partitions
            .insert(partition_key(&subject), service.clone());
        TestBranchPartition { service }
    }
}

#[cfg(test)]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
