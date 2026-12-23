//! The scheduled owner of one parametrizer partition and the table its followers read.
//!
//! Layer: data plane.
//! - **Owns.** One registry's lifetime, its immutable table and one view per cluster node.
//! - **Depends on.** Scheduled partition identity, the order of its parametrizer's keys, pure
//!   admission decisions and typed reports.
//! - **Must not know.** Plexus text, message payloads or another partition's registry.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "owns the branch lifetime of one scheduled partition"
    )
)]

use std::{collections::BTreeSet, num::NonZeroUsize};

mod install;
mod lifecycle_offers;
mod maintenance;
mod requests;
mod walk;

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use imbl::{GenericOrdMap, shared_ptr::DefaultSharedPtr};
use meticulous::OptionExt as _;
use nervix_interconnect::{
    BranchActivitySource, BranchDecisionChange, BranchDecisionKind, BranchOwnershipAnswer,
    BranchOwnershipRequest, BranchOwnershipResponse, BranchPartitionSubject, BranchPlaceMode,
    BranchTableEntryWire, BranchTablePageRequest, BranchTablePublication, PartitionClaimOutcome,
    PartitionClaimStep, PartitionClaimSubject, PoolClass, ReleasedBranch, ReleasedKey,
    RemoteOperationFailure, RemoteOperationSubject, RuntimeStateKind,
};
use nervix_models::{
    ClusterNodeName, DomainName, DomainNodeRef, DomainNodeUnitRef, ModelKind, ModelName, NodeRef,
    ParametrizerName, PartitionEpochNumber, RemoteBranchKey, Timestamp, Unit, parse_duration_text,
};
use nervix_primitives::{
    publication::ArcSwap,
    sync::{Arc, Mutex, StdArc, blocking, watch},
    task::AbortOnDropHandle,
    time::Instant,
};
pub(super) use walk::{BranchWalk, WalkedBranch};

use super::{
    BranchKey, BranchRegistry, BranchSnapshotEntry, NodeSave, PersistedRuntimeStateEntry,
    RelayPartitioning, Runtime,
    branch_key_order::{BranchKeyOrder, BranchSortKey, OrderedBranchKey},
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

/// A partition's branches in the order of their keys. The message path finds one branch in it, and
/// a read walks it from any key on.
type BranchMap = GenericOrdMap<BranchSortKey, TableBranch, DefaultSharedPtr>;

/// One branch of a table: its key, whose values sort it there, and what the owner decided for it.
#[derive(Clone)]
pub(super) struct TableBranch {
    pub(super) key: BranchKey,
    pub(super) entry: BranchTableEntry,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct BranchTableEntry {
    pub(super) incarnation: u64,
    pub(super) draining: bool,
    pending_forget: Option<Unit>,
}

/// The owner's immutable publication. Only the owner constructs its next value.
#[derive(Clone)]
pub(super) struct BranchTable {
    order: BranchKeyOrder,
    pub(super) branches: BranchMap,
    /// How many of `branches` drain. Only a partition transition drains a branch, so an owner
    /// that counts them asks about single branches only while one lasts.
    draining: usize,
    pub(super) version: u64,
}

impl BranchTable {
    fn empty(order: BranchKeyOrder) -> Self {
        Self {
            order,
            branches: BranchMap::new(),
            draining: 0,
            version: 0,
        }
    }

    /// `key` in this table's order, or nothing when its parametrizer declares other key fields.
    pub(super) fn ordered(&self, key: BranchKey) -> Option<OrderedBranchKey> {
        self.order.ordered(key)
    }

    fn entry(&self, key: &BranchKey) -> Option<BranchTableEntry> {
        let branch = self.branches.get(&self.order.sort_bytes(key)?)?;
        Some(branch.entry)
    }

    pub(super) fn is_draining(&self, key: &BranchKey) -> bool {
        self.draining > 0 && self.entry(key).is_some_and(|entry| entry.draining)
    }

    /// Adds the branch that begins its lifetime `incarnation` under `key`.
    fn admit(&mut self, key: OrderedBranchKey, incarnation: u64, pending_forget: Option<Unit>) {
        let (sort_key, key) = key.into_parts();
        let entry = BranchTableEntry {
            incarnation,
            draining: false,
            pending_forget,
        };
        let replaced = self.branches.insert(sort_key, TableBranch { key, entry });
        self.uncount_draining(replaced);
    }

    fn drain(&mut self, key: &BranchKey) {
        let Some(sort_bytes) = self.order.sort_bytes(key) else {
            return;
        };
        if let Some(branch) = self.branches.get_mut(&sort_bytes)
            && !branch.entry.draining
        {
            branch.entry.draining = true;
            self.draining = self
                .draining
                .checked_add(1)
                .verified("the table counts at most its own entries");
        }
    }

    fn remove(&mut self, key: &BranchKey) -> Option<BranchTableEntry> {
        let removed = self.branches.remove(&self.order.sort_bytes(key)?)?;
        let entry = removed.entry;
        self.uncount_draining(Some(removed));
        Some(entry)
    }

    /// Forgets that `gone` drained, when it did, after it left the table.
    fn uncount_draining(&mut self, gone: Option<TableBranch>) {
        if gone.is_some_and(|gone| gone.entry.draining) {
            self.draining = self
                .draining
                .checked_sub(1)
                .verified("the entry was counted when it began to drain");
        }
    }

    /// Stores `key` in place of the equal one, whose external origin it replaces.
    fn replace_key(&mut self, key: OrderedBranchKey) {
        let (sort_key, key) = key.into_parts();
        let branch = self
            .branches
            .get_mut(&sort_key)
            .verified("the registry replaced the origin of a branch this table holds");
        branch.key = key;
    }
}

/// The one view this cluster node keeps of a partition's published table. It has no eviction
/// method and receives only the owner's typed decisions or its complete resynchronization.
#[derive(Clone)]
pub(super) struct BranchTableView {
    order: BranchKeyOrder,
    pub(super) branches: BranchMap,
    pub(super) version: u64,
    owner: Option<ClusterNodeName>,
}

impl BranchTableView {
    /// The view of a node that no table of the partition's owner has reached.
    fn empty(order: BranchKeyOrder) -> Self {
        Self {
            order,
            branches: BranchMap::new(),
            version: 0,
            owner: None,
        }
    }

    /// The view that shares `table`, the publication of its owner `owner`.
    fn of_table(table: &BranchTable, owner: ClusterNodeName) -> Self {
        Self {
            order: table.order.clone(),
            branches: table.branches.clone(),
            version: table.version,
            owner: Some(owner),
        }
    }

    pub(super) fn entry(&self, key: &BranchKey) -> Option<BranchTableEntry> {
        let branch = self.branches.get(&self.order.sort_bytes(key)?)?;
        Some(branch.entry)
    }

    /// A change's key in this view's order, or nothing when it is no key of the parametrizer.
    fn decoded(&self, key: RemoteBranchKey) -> Option<OrderedBranchKey> {
        self.order
            .ordered(BranchKey::from_remote_key(key).ok().flatten()?)
    }

    pub(super) fn apply(&self, publication: &BranchTablePublication) -> Option<Self> {
        if publication.version <= self.version {
            return Some(self.clone());
        }
        let mut next = self.clone();
        for change in &publication.changes {
            let (sort_key, key) = next.decoded(change.key.clone())?.into_parts();
            match change.kind {
                BranchDecisionKind::Create | BranchDecisionKind::Keep => {
                    if change.kind == BranchDecisionKind::Keep
                        && next.branches.get(&sort_key)?.entry.incarnation != change.incarnation
                    {
                        return None;
                    }
                    let entry = BranchTableEntry {
                        incarnation: change.incarnation,
                        draining: false,
                        pending_forget: None,
                    };
                    // A kept branch takes the external origin of the key this change names.
                    next.branches.insert(sort_key, TableBranch { key, entry });
                }
                BranchDecisionKind::Drain => {
                    let entry = &mut next.branches.get_mut(&sort_key)?.entry;
                    if entry.incarnation != change.incarnation {
                        return None;
                    }
                    entry.draining = true;
                }
                BranchDecisionKind::Remove => {
                    if next
                        .branches
                        .get(&sort_key)
                        .is_some_and(|branch| branch.entry.incarnation == change.incarnation)
                    {
                        next.branches.remove(&sort_key);
                    }
                }
            }
        }
        next.version = publication.version;
        Some(next)
    }

    pub(super) fn replace_from_wire(
        order: BranchKeyOrder,
        owner: ClusterNodeName,
        version: u64,
        entries: Vec<BranchTableEntryWire>,
    ) -> Option<Self> {
        let mut next = Self::empty(order);
        for held in entries {
            let (sort_key, key) = next.decoded(held.key)?.into_parts();
            let entry = BranchTableEntry {
                incarnation: held.incarnation,
                draining: held.draining,
                pending_forget: None,
            };
            next.branches.insert(sort_key, TableBranch { key, entry });
        }
        next.version = version;
        next.owner = Some(owner);
        Some(next)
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
    pub(super) peers: Vec<ClusterNodeName>,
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

    /// An owner that holds no branch yet, whose table keeps the parametrizer's keys in `order`.
    pub(super) fn new(
        subject: BranchPartitionSubject,
        limit: NonZeroUsize,
        ttl: std::time::Duration,
        peers: Vec<ClusterNodeName>,
        order: BranchKeyOrder,
    ) -> Self {
        Self {
            registry: BranchRegistry::new(),
            table: BranchTable::empty(order),
            subject,
            limit,
            ttl,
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
    /// The checkpoint's revision is installed after its final entry.
    fn restore_entry(
        &mut self,
        key: OrderedBranchKey,
        last_ingestion: Timestamp,
        incarnation: u64,
    ) {
        self.limit_needs_trim = true;
        self.registry
            .insert_restored(key.key().clone(), last_ingestion, incarnation, ());
        self.table.admit(key, incarnation, None);
    }

    /// Remove only this owner's least recently active branches when a new schedule lowers its
    /// share. A newly placed or claimed branch is protected until its answer is published.
    fn trim_to_limit(&mut self, protected: Option<&BranchKey>) -> Option<BranchTablePublication> {
        self.limit_needs_trim = false;
        let excess = self.active_branches().checked_sub(self.limit.get())?;
        if excess == 0 {
            return None;
        }
        let table = &self.table;
        let removed = self.registry.evict_lru_matching(excess, |key| {
            !table.is_draining(key) && protected.is_none_or(|protected| protected != key)
        });
        assert_eq!(
            removed.len(),
            excess,
            "a nonzero share leaves enough unprotected active branches to retire"
        );
        let changes = removed
            .into_iter()
            .map(|(key, _)| {
                let incarnation = self
                    .table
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

    /// How many branches count toward this partition's share of the limit. A draining branch
    /// belongs to the partition that claims it.
    fn active_branches(&self) -> usize {
        self.registry
            .len()
            .checked_sub(self.table.draining)
            .verified("every branch of the table is one of the registry")
    }

    /// The least recently active branch that counts toward the limit.
    fn least_recent_branch(&self) -> Option<&BranchKey> {
        self.registry
            .branches()
            .map(|(key, _)| key)
            .find(|key| !self.table.is_draining(key))
    }

    /// Decide synchronously from this partition's registry, then publish removal and creation as
    /// one immutable revision. The entry point still holds the source record while the caller
    /// distributes that revision.
    pub(super) fn place(&mut self, key: OrderedBranchKey, accepted_at: Timestamp) -> PlacedBranch {
        if self.limit_needs_trim {
            let protected = key.key().clone();
            let mut placed = self.place_decided(key, accepted_at);
            placed.publication = self.append_limit_removals(placed.publication, Some(&protected));
            placed
        } else {
            self.place_decided(key, accepted_at)
        }
    }

    fn place_decided(&mut self, ordered: OrderedBranchKey, accepted_at: Timestamp) -> PlacedBranch {
        let key = ordered.key().clone();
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
        let active = self.active_branches();
        // A present key is always kept, and a new key below the limit retires no other.
        let candidate = if present || active < self.limit.get() {
            None
        } else {
            self.least_recent_branch()
        };
        match decide_branch_placement(present, active, self.limit, candidate) {
            BranchPlacementDecision::Keep => {
                self.refresh_activity(&key, accepted_at);
                let incarnation = self
                    .registry
                    .incarnation_of(&key)
                    .verified("the branch found by the decision remains in this registry");
                let publication = origin_changed.then(|| {
                    self.table.replace_key(ordered);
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
                    self.table.remove(&retired);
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
                self.table.admit(ordered, incarnation, None);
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
        ordered: OrderedBranchKey,
        last_activity: Timestamp,
        incarnation: u64,
        holder: Unit,
    ) -> BranchTablePublication {
        let key = ordered.key().clone();
        let retire = if self.active_branches() < self.limit.get() {
            None
        } else {
            self.least_recent_branch().cloned()
        };
        let mut changes = Vec::new();
        if let Some(retired) = retire {
            let old_incarnation = self
                .registry
                .incarnation_of(&retired)
                .verified("the retirement candidate came from this registry");
            self.registry.remove(&retired);
            self.table.remove(&retired);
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
        self.table.admit(ordered, incarnation, Some(holder));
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
            let ordered = self
                .table
                .ordered(key.clone())
                .verified("the registry holds an equal key, which this table's order describes");
            self.table.replace_key(ordered);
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
        let Some(entry) = self
            .registry
            .snapshot_entries()
            .into_iter()
            .find(|entry| &entry.key == key)
        else {
            return (PartitionClaimOutcome::NotHeld, None);
        };
        let outcome = PartitionClaimOutcome::Released(ReleasedKey::Branch(ReleasedBranch {
            incarnation: entry.incarnation,
            last_activity: entry.last_ingestion,
            checkpoints: Vec::new(),
        }));
        let draining = self.table.is_draining(key);
        if decide_branch_lifetime(true, draining, BranchLifetimeIntent::ReleaseForClaim)
            == BranchLifetimeDecision::Keep
        {
            return (outcome, None);
        }
        self.table.drain(key);
        self.registry.set_version(
            self.registry
                .version()
                .checked_add(1)
                .verified("a released branch has room for its next registry revision"),
        );
        self.table.version = self.registry.version();
        (
            outcome,
            Some(BranchTablePublication {
                subject: self.subject.clone(),
                version: self.table.version,
                changes: vec![BranchDecisionChange {
                    key: BranchKey::to_remote_key(&Some(key.clone())),
                    incarnation: entry.incarnation,
                    kind: BranchDecisionKind::Drain,
                }],
            }),
        )
    }

    fn forget(&mut self, key: &BranchKey) -> Option<BranchTablePublication> {
        let incarnation = self.registry.incarnation_of(key);
        if decide_branch_lifetime(
            incarnation.is_some(),
            self.table.is_draining(key),
            BranchLifetimeIntent::ForgetAfterClaim,
        ) != BranchLifetimeDecision::Remove
        {
            return None;
        }
        let incarnation = incarnation.verified("the removal decision found this branch");
        self.registry.remove(key);
        self.refresh_holdings();
        self.table.remove(key);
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

    pub(super) fn expire(&mut self, now: Timestamp) -> Option<BranchTablePublication> {
        let expired = self.registry.idle_keys(now, self.ttl, |key, _| {
            self.table.is_draining(key)
                || self
                    .transition
                    .as_ref()
                    .is_some_and(|transition| transition.misplaces(&Some(key.clone())))
        });
        if expired.is_empty() {
            return None;
        }
        let mut changes = Vec::with_capacity(expired.len());
        for key in expired {
            if decide_branch_lifetime(
                self.registry.contains_key(&key),
                self.table.is_draining(&key),
                BranchLifetimeIntent::ExpireIdle,
            ) != BranchLifetimeDecision::Remove
            {
                continue;
            }
            let incarnation = self
                .registry
                .incarnation_of(&key)
                .verified("the idle key came from this same registry");
            self.registry.remove(&key);
            self.table.remove(&key);
            changes.push(BranchDecisionChange {
                key: BranchKey::to_remote_key(&Some(key)),
                incarnation,
                kind: BranchDecisionKind::Remove,
            });
        }
        if changes.is_empty() {
            return None;
        }
        self.refresh_holdings();
        self.table.version = self.registry.version();
        Some(BranchTablePublication {
            subject: self.subject.clone(),
            version: self.table.version,
            changes,
        })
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
    changed: watch::Sender<u64>,
    /// How many branches the published table has created, a claimed key's included. The owner's
    /// offers of its registry follow it.
    created: watch::Sender<u64>,
    maintenance: blocking::Mutex<Option<AbortOnDropHandle<()>>>,
}

impl ParametrizerPartitionService {
    pub(super) fn new(
        subject: BranchPartitionSubject,
        owner: Option<ParametrizerPartition>,
        scheduled_owner: ClusterNodeName,
        partitioning: RelayPartitioning,
        order: BranchKeyOrder,
        generation: u64,
    ) -> Arc<Self> {
        let view = match &owner {
            Some(owner) => BranchTableView::of_table(&owner.table, scheduled_owner.clone()),
            // A follower has no authoritative table until the owner sends a full publication or
            // answers a query. An empty starting view must not authorize removing retained
            // branch state after a schedule handoff.
            None => BranchTableView::empty(order),
        };
        let version = view.version;
        Arc::new(Self {
            subject,
            scheduled_owner,
            partitioning,
            generation,
            owner: Mutex::new(owner),
            view: ArcSwap::from(StdArc::new(view)),
            changed: watch::channel(version).0,
            created: watch::channel(0).0,
            maintenance: blocking::Mutex::new(None),
        })
    }

    pub(super) fn changes(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    /// Whether this service still stands for `subject` under the same owner, with the keys in the
    /// order their schema declares now.
    fn stands_for(
        &self,
        subject: &BranchPartitionSubject,
        scheduled_owner: &ClusterNodeName,
        order: &BranchKeyOrder,
    ) -> bool {
        self.subject == *subject
            && self.scheduled_owner == *scheduled_owner
            && self.view.load().order == *order
    }

    /// Applies a decision of the partition's owner to this node's view, as a follower does. Returns
    /// whether the decision continues the table this node follows.
    pub(super) fn publish(&self, publication: &BranchTablePublication) -> bool {
        if publication.subject != self.subject {
            return false;
        }
        let valid = std::cell::Cell::new(true);
        self.view.rcu(|current| match current.apply(publication) {
            Some(next) => {
                // RCU may retry after another publication wins its compare-and-swap. The
                // notification must describe the final attempt, not an earlier failed one.
                valid.set(true);
                StdArc::new(next)
            }
            None => {
                valid.set(false);
                current.clone()
            }
        });
        if valid.get() {
            self.announce(publication);
        }
        valid.get()
    }

    /// Shows the followers on this node the table of `owner`, the partition this node owns, as its
    /// decision `publication` leaves it. The view shares the table's branches, so the node keeps
    /// each of them once and applies each decision once.
    pub(super) fn publish_own(
        &self,
        owner: &ParametrizerPartition,
        publication: &BranchTablePublication,
    ) {
        if owner.needs_resync {
            // The table may hold a removal whose registry is not durable yet, which no follower may
            // see. The view takes this decision alone, and the whole table once the registry is
            // persisted.
            self.publish(publication);
            return;
        }
        self.show(BranchTableView::of_table(
            &owner.table,
            self.scheduled_owner.clone(),
        ));
        self.announce(publication);
    }

    /// Wakes whoever waits for the decision `publication`, which this node's view already shows.
    fn announce(&self, publication: &BranchTablePublication) {
        // Only a removal or drain can make a follower's retained handle stale. A create
        // already answers its waiting entry point; waking every follower to scan all its
        // handles would make admitting many distinct keys quadratic.
        if publication.changes.iter().any(|change| {
            matches!(
                change.kind,
                BranchDecisionKind::Remove | BranchDecisionKind::Drain
            )
        }) {
            self.changed.send_replace(self.view.load().version);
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
    }

    /// Makes `view` this node's view, unless the node already follows a later table of its owner.
    fn show(&self, view: BranchTableView) {
        let view = StdArc::new(view);
        self.view.rcu(|current| {
            if current.owner == view.owner && current.version > view.version {
                current.clone()
            } else {
                view.clone()
            }
        });
    }

    fn replace_view(&self, view: BranchTableView) {
        self.show(view);
        self.changed.send_replace(self.view.load().version);
    }

    /// Refresh the owner's local followers from its persisted full table after a missed change.
    fn replace_from_owner(&self, owner: &ParametrizerPartition) {
        self.replace_view(BranchTableView::of_table(
            &owner.table,
            self.scheduled_owner.clone(),
        ));
    }

    /// A full table from the currently scheduled owner supersedes the old owner's revision.
    /// A promoted replica can resume from a lower durable revision than a follower last saw.
    fn replace_view_after_handoff(&self, view: BranchTableView) {
        let version = view.version;
        self.view.store(StdArc::new(view));
        self.changed.send_replace(version);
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
    #[error("the parametrizer's key schema is not resolved")]
    UnresolvedKeySchema,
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
    #[error("the partition owner returned an unexpected answer")]
    UnexpectedAnswer,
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
        let Some(service) = self.inner.parametrizer_partitions.get(&key) else {
            return Err(Report::new(BranchOwnershipError::Unavailable));
        };
        let service = service.value().clone();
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
            "a follower subscribes to one installed partition's revision before waiting; the map \
             guard is released immediately",
            self.inner.parametrizer_partitions.get(&key),
        )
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
        let key = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                domain.clone(),
                ModelKind::Parametrizer,
                ModelName::from(parametrizer),
            ),
            unit,
        );
        let service = {
            let Some(service) = nervix_primitives::expect_lint!(
                nervix::sync_acquisition,
                "one short lookup finds the partition's published view and releases the map guard",
                self.inner.parametrizer_partitions.get(&key),
            ) else {
                return Err(Report::new(BranchOwnershipError::Unavailable));
            };
            service.value().clone()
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
        if let Some(service) = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one short lookup reads the installed service for this exact partition and releases \
             its guard before any owner request",
            self.inner.parametrizer_partitions.get(&key),
        ) && service.subject == *subject
        {
            return Ok(service.value().clone());
        }
        // During cluster preparation, the previous epoch remains live on peers whose old
        // entry points have not switched yet. Its owner and table remain authoritative for
        // those old requests until activation retires them together.
        let previous = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one short lookup reads the previous installed epoch while preparation is in flight",
            self.inner
                .previous_parametrizer_partitions
                .get(&(key, subject.epoch)),
        );
        if let Some(service) = previous
            && service.subject == *subject
        {
            return Ok(service.value().clone());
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
        let view = self
            .fetch_branch_partition_view(&subject, owner, None)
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
                self.answer_branch_table_page(request).result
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
                let order = self
                    .branch_partition_service(subject)?
                    .view
                    .load()
                    .order
                    .clone();
                return BranchTableView::replace_from_wire(order, owner, page_version, entries)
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
            .iter()
            .filter(|service| &service.key().entity.domain == domain)
            .map(|service| (service.key().clone(), service.value().clone()))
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
            let has_owner = service.owner.lock().await.is_some();
            self.inner
                .parametrizer_partitions
                .insert(key, service.clone());
            if has_owner && service.maintenance.lock().is_none() {
                self.start_parametrizer_partition_maintenance(&service);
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
        ordered: &OrderedBranchKey,
    ) -> Result<(), RemoteOperationFailure> {
        let key = ordered.key();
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
            ordered.clone(),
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
                BranchDecisionKind::Keep | BranchDecisionKind::Drain => {}
            }
        }
        service.publish_own(owner, &publication);
        if owner.needs_resync {
            service.replace_from_owner(owner);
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
            && let Some(branch) = owner.table.branches.get_mut(ordered.sort_key())
        {
            branch.entry.pending_forget = None;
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
            service.publish_own(owner, &publication);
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
            self.service.publish(&publication),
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
        self.service.replace_view(test_table_view(
            self.service.scheduled_owner.clone(),
            version,
            branches,
        ));
    }

    /// Places `key` in the partition this node owns, as its owner does for a first record of the
    /// key accepted at `at`, and publishes the decision to this node's view. Returns the branch's
    /// incarnation.
    pub(super) async fn place(&self, key: &BranchKey, at: Timestamp) -> u64 {
        let mut guard = self.service.owner.lock().await;
        let owner = guard
            .as_mut()
            .expect("the test partition is owned by this node");
        let ordered = owner
            .table
            .ordered(key.clone())
            .expect("a test key names one tenant");
        let placed = owner.place(ordered, at);
        if let Some(publication) = &placed.publication {
            self.service.publish_own(owner, publication);
        }
        placed.incarnation
    }
}

/// The order of the keys a test partition holds: one text field, `tenant`.
#[cfg(test)]
pub(super) fn tenant_order() -> BranchKeyOrder {
    BranchKeyOrder::of(&[nervix_models::SchemaField {
        name: nervix_models::FieldName::parse("tenant").expect("valid test field"),
        ty: nervix_models::ParseAsType::String,
        optional: false,
        sensitive: false,
    }])
}

#[cfg(test)]
fn test_table_view(
    owner: ClusterNodeName,
    version: u64,
    branches: impl IntoIterator<Item = (BranchKey, u64)>,
) -> BranchTableView {
    BranchTableView::replace_from_wire(
        tenant_order(),
        owner,
        version,
        branches
            .into_iter()
            .map(|(key, incarnation)| BranchTableEntryWire {
                key: BranchKey::to_remote_key(&Some(key)),
                incarnation,
                draining: false,
            })
            .collect(),
    )
    .expect("the test table holds valid keys")
}

#[cfg(test)]
impl Runtime {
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
            tenant_order(),
        );
        let service = ParametrizerPartitionService::new(
            subject.clone(),
            Some(registry),
            owner,
            RelayPartitioning::Whole,
            tenant_order(),
            1,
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
            tenant_order(),
            1,
        );
        self.inner
            .parametrizer_partitions
            .insert(partition_key(&subject), service.clone());
        TestBranchPartition { service }
    }
}

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_models::FieldName;

    use super::*;
    use crate::runtime_schema::RuntimeValue;

    pub(super) fn tenant(name: &str) -> BranchKey {
        BranchKey::from_fields([(
            FieldName::parse("tenant").expect("valid test field"),
            RuntimeValue::String(name.to_owned()),
        )])
        .assured("one field forms a branch key")
    }

    /// `key` as the table of a test partition holds it.
    pub(super) fn ordered(key: &BranchKey) -> OrderedBranchKey {
        tenant_order()
            .ordered(key.clone())
            .assured("a test key names one tenant")
    }

    pub(super) fn at(millis: i64) -> Timestamp {
        Timestamp::from_unix_nanos(millis * 1_000_000)
    }

    pub(super) fn subject() -> BranchPartitionSubject {
        BranchPartitionSubject {
            domain: DomainName::parse("default").expect("valid domain"),
            parametrizer: ParametrizerName::parse("tenants").expect("valid parametrizer"),
            unit: Unit::SINGLE,
            epoch: PartitionEpochNumber::FIRST,
        }
    }

    #[test]
    fn promoted_owner_replaces_a_followers_newer_but_obsolete_table() {
        let lost_owner = ClusterNodeName::parse("node-3").expect("valid node");
        let promoted_owner = ClusterNodeName::parse("node-2").expect("valid node");
        let follower = ParametrizerPartitionService::new(
            subject(),
            None,
            lost_owner.clone(),
            RelayPartitioning::Whole,
            tenant_order(),
            1,
        );
        assert!(
            follower.view.load().owner.is_none(),
            "an empty follower view cannot claim to be the owner's table"
        );
        let old = test_table_view(lost_owner, 100, [(tenant("old"), 100)]);
        follower.replace_view(old);

        let recovered = test_table_view(promoted_owner.clone(), 80, [(tenant("recovered"), 80)]);
        // A follower may query the promoted owner before its first full publication arrives.
        follower.replace_view(recovered);
        assert_eq!(follower.view.load().owner.as_ref(), Some(&promoted_owner));
        assert!(follower.view.load().entry(&tenant("old")).is_none());
        assert!(follower.view.load().entry(&tenant("recovered")).is_some());

        // A delayed query from that same owner must not roll back its newer publication.
        let delayed = test_table_view(promoted_owner, 79, [(tenant("obsolete"), 79)]);
        follower.replace_view(delayed);
        assert!(follower.view.load().entry(&tenant("recovered")).is_some());
        assert!(follower.view.load().entry(&tenant("obsolete")).is_none());
    }

    #[test]
    fn a_node_shows_the_table_it_owns_without_a_removal_that_is_not_durable() {
        let owner = ParametrizerPartition::new(
            subject(),
            NonZeroUsize::new(8).expect("positive limit"),
            std::time::Duration::from_secs(60),
            Vec::new(),
            tenant_order(),
        );
        let service = ParametrizerPartitionService::new(
            subject(),
            Some(owner),
            ClusterNodeName::parse("node-1").expect("valid owner"),
            RelayPartitioning::Whole,
            tenant_order(),
            1,
        );
        let mut changes = service.changes();
        let mut guard = service
            .owner
            .try_lock()
            .assured("only this test uses the partition");
        let owner = guard.as_mut().assured("the service owns its partition");

        let created = owner
            .place(ordered(&tenant("A")), at(1))
            .publication
            .expect("a new key is a decision");
        service.publish_own(owner, &created);
        let view = service.view.load_full();
        assert!(
            view.branches.ptr_eq(&owner.table.branches),
            "the owner's node keeps each branch of its table once"
        );
        assert_eq!(view.version, created.version);
        assert!(
            !changes
                .has_changed()
                .assured("the service keeps its sender"),
            "a creation takes no branch away from a follower"
        );

        // The registry that no longer names the expired branch could not be persisted.
        owner.expire(at(60_002)).expect("the idle branch expires");
        owner.needs_resync = true;
        let next = owner
            .place(ordered(&tenant("B")), at(60_003))
            .publication
            .expect("a new key is a decision");
        service.publish_own(owner, &next);
        let view = service.view.load_full();
        assert!(view.entry(&tenant("B")).is_some());
        assert!(
            view.entry(&tenant("A")).is_some(),
            "a follower sees no removal before it is durable"
        );

        service.replace_from_owner(owner);
        let view = service.view.load_full();
        assert!(view.entry(&tenant("A")).is_none());
        assert!(view.entry(&tenant("B")).is_some());
        assert!(
            changes
                .has_changed()
                .assured("the service keeps its sender")
        );
        changes.mark_unchanged();

        owner.needs_resync = false;
        let expired = owner.expire(at(120_004)).expect("the idle branch expires");
        service.publish_own(owner, &expired);
        assert!(service.view.load().entry(&tenant("B")).is_none());
        assert!(
            changes
                .has_changed()
                .assured("the service keeps its sender"),
            "a removal wakes the followers that hold the branch"
        );
    }

    #[test]
    fn capacity_eviction_and_creation_are_one_partition_table_revision() {
        let mut owner = ParametrizerPartition::new(
            subject(),
            NonZeroUsize::new(2).expect("positive limit"),
            std::time::Duration::from_secs(60),
            Vec::new(),
            tenant_order(),
        );
        let a = tenant("A");
        let b = tenant("B");
        let c = tenant("C");
        let created_a = owner.place(ordered(&a), at(1));
        let created_b = owner.place(ordered(&b), at(2));
        owner.place(ordered(&a), at(3));
        let created_c = owner.place(ordered(&c), at(4));
        assert_eq!(owner.registry.len(), 2);
        assert!(owner.registry.contains_key(&a));
        assert!(!owner.registry.contains_key(&b));
        assert!(owner.registry.contains_key(&c));
        let publication = created_c.publication.expect("new key publishes a decision");
        assert_eq!(publication.changes.len(), 2);
        assert_eq!(publication.changes[0].kind, BranchDecisionKind::Remove);
        assert_eq!(publication.changes[1].kind, BranchDecisionKind::Create);

        let first = BranchTableView::empty(tenant_order())
            .apply(&created_a.publication.expect("first creation"))
            .expect("valid first publication")
            .apply(&created_b.publication.expect("second creation"))
            .expect("valid second publication");
        let after = first.apply(&publication).expect("valid atomic publication");
        assert!(after.entry(&a).is_some());
        assert!(after.entry(&b).is_none());
        assert!(after.entry(&c).is_some());
        assert_eq!(after.version, publication.version);
        assert_eq!(
            after
                .apply(&publication)
                .expect("duplicate is idempotent")
                .version,
            publication.version
        );
    }

    #[test]
    fn lowering_a_partition_share_removes_its_oldest_branches_without_another_record() {
        let mut owner = ParametrizerPartition::new(
            subject(),
            NonZeroUsize::new(3).expect("positive limit"),
            std::time::Duration::from_secs(60),
            Vec::new(),
            tenant_order(),
        );
        let a = tenant("A");
        let b = tenant("B");
        let c = tenant("C");
        let created = [
            owner
                .place(ordered(&a), at(1))
                .publication
                .expect("A is new"),
            owner
                .place(ordered(&b), at(2))
                .publication
                .expect("B is new"),
            owner
                .place(ordered(&c), at(3))
                .publication
                .expect("C is new"),
        ];
        owner.limit = NonZeroUsize::new(1).expect("positive share");
        owner.limit_needs_trim = true;
        let removed = owner
            .trim_to_limit(None)
            .expect("the lower share removes two branches");
        assert_eq!(
            removed
                .changes
                .iter()
                .map(|change| change.key.clone())
                .collect::<Vec<_>>(),
            vec![
                BranchKey::to_remote_key(&Some(a.clone())),
                BranchKey::to_remote_key(&Some(b.clone())),
            ]
        );
        assert_eq!(owner.registry.len(), 1);
        assert!(owner.registry.contains_key(&c));
        let before = created
            .iter()
            .fold(BranchTableView::empty(tenant_order()), |view, change| {
                view.apply(change).expect("each creation applies")
            });
        let after = before.apply(&removed).expect("the removal applies");
        assert!(after.entry(&a).is_none());
        assert!(after.entry(&b).is_none());
        assert!(after.entry(&c).is_some());
    }

    #[test]
    fn a_record_at_a_lowered_share_keeps_its_branch_and_removes_older_branches() {
        let mut owner = ParametrizerPartition::new(
            subject(),
            NonZeroUsize::new(3).expect("positive limit"),
            std::time::Duration::from_secs(60),
            Vec::new(),
            tenant_order(),
        );
        let a = tenant("A");
        let b = tenant("B");
        let c = tenant("C");
        owner.place(ordered(&a), at(1));
        owner.place(ordered(&b), at(2));
        owner.place(ordered(&c), at(3));
        owner.limit = NonZeroUsize::new(1).expect("positive share");
        owner.limit_needs_trim = true;
        let kept = owner.place(ordered(&a), at(4));
        let changes = kept.publication.expect("the older branches are removed");
        assert_eq!(changes.changes.len(), 2);
        assert!(
            changes
                .changes
                .iter()
                .all(|change| change.kind == BranchDecisionKind::Remove)
        );
        assert_eq!(owner.registry.len(), 1);
        assert!(owner.registry.contains_key(&a));
        assert!(!owner.registry.contains_key(&b));
        assert!(!owner.registry.contains_key(&c));
    }

    #[test]
    fn equal_timestamp_activity_still_moves_a_branch_to_the_back_of_lru() {
        let mut owner = ParametrizerPartition::new(
            subject(),
            NonZeroUsize::new(2).expect("positive limit"),
            std::time::Duration::from_secs(60),
            Vec::new(),
            tenant_order(),
        );
        let a = tenant("A");
        let b = tenant("B");
        owner.place(ordered(&a), at(1));
        let b_incarnation = owner.place(ordered(&b), at(1)).incarnation;
        owner.place(ordered(&a), at(1));
        owner.place(ordered(&tenant("C")), at(1));
        assert!(owner.registry.contains_key(&a));
        assert!(!owner.registry.contains_key(&b));

        owner.place(ordered(&b), at(2));
        assert!(!owner.report(&b, b_incarnation, at(3)).0);
        assert_eq!(owner.registry.last_activity_of(&b), Some(at(2)));
    }

    #[test]
    fn an_inherited_key_keeps_its_lifetime_when_its_external_shard_changes() {
        use nervix_models::{ExternalPartition, InheritedPartitionOrigin};

        let origin = |partition, epoch| InheritedPartitionOrigin {
            partition: ExternalPartition::new(partition),
            epoch: PartitionEpochNumber::new(
                std::num::NonZeroU64::new(epoch).expect("positive epoch"),
            ),
            unit: Unit::SINGLE,
        };
        let key = |partition, epoch| {
            BranchKey::from_inherited_fields(
                [(
                    FieldName::parse("tenant").expect("valid field"),
                    RuntimeValue::String("alpha".to_owned()),
                )],
                origin(partition, epoch),
            )
            .expect("valid inherited key")
        };
        let mut owner = ParametrizerPartition::new(
            subject(),
            NonZeroUsize::new(2).expect("positive limit"),
            std::time::Duration::from_secs(60),
            Vec::new(),
            tenant_order(),
        );
        let old = key(7, 1);
        let new = key(13, 2);
        let created = owner.place(ordered(&old), at(1));
        let (reported, publication) = owner.report(&new, created.incarnation, at(2));
        assert!(reported);
        assert_eq!(owner.registry.len(), 1);
        assert_eq!(
            owner
                .registry
                .stored_key(&new)
                .and_then(BranchKey::inherited_origin),
            new.inherited_origin(),
        );
        let publication = publication.expect("the new origin reaches followers");
        assert_eq!(publication.changes[0].kind, BranchDecisionKind::Keep);
        let follower = BranchTableView::empty(tenant_order())
            .apply(&created.publication.expect("creation was published"))
            .expect("create")
            .apply(&publication)
            .expect("keep");
        assert_eq!(follower.branches.len(), 1);
        assert_eq!(
            follower
                .branches
                .values()
                .next()
                .and_then(|branch| branch.key.inherited_origin()),
            new.inherited_origin(),
        );
    }

    #[test]
    fn a_delayed_older_report_does_not_change_lru_order() {
        let mut owner = ParametrizerPartition::new(
            subject(),
            NonZeroUsize::new(2).expect("positive limit"),
            std::time::Duration::from_secs(60),
            Vec::new(),
            tenant_order(),
        );
        let a = tenant("A");
        let b = tenant("B");
        let a_incarnation = owner.place(ordered(&a), at(1)).incarnation;
        owner.place(ordered(&b), at(2));
        assert!(owner.report(&a, a_incarnation, at(0)).0);
        owner.place(ordered(&tenant("C")), at(3));
        assert!(!owner.registry.contains_key(&a));
        assert!(owner.registry.contains_key(&b));
    }

    #[test]
    fn a_released_key_survives_expiry_until_the_claimant_forgets_it() {
        let mut owner = ParametrizerPartition::new(
            subject(),
            NonZeroUsize::new(2).expect("positive limit"),
            std::time::Duration::from_millis(5),
            Vec::new(),
            tenant_order(),
        );
        let a = tenant("A");
        let created = owner.place(ordered(&a), at(1));
        let incarnation = created.incarnation;
        let (released, draining) = owner.release(&a);
        assert!(matches!(
            released,
            PartitionClaimOutcome::Released(ReleasedKey::Branch(_))
        ));
        let draining = draining.expect("first release publishes a drain");
        assert_eq!(draining.changes[0].kind, BranchDecisionKind::Drain);
        assert!(
            owner.release(&a).1.is_none(),
            "retry must keep the same lifetime"
        );
        assert!(
            owner.expire(at(20)).is_none(),
            "a claim cannot lose the held key"
        );
        assert_eq!(owner.registry.incarnation_of(&a), Some(incarnation));
        let removed = owner.forget(&a).expect("forget publishes removal");
        assert_eq!(removed.changes[0].kind, BranchDecisionKind::Remove);
        assert!(owner.forget(&a).is_none(), "forget is idempotent");
        let after = BranchTableView::empty(tenant_order())
            .apply(&created.publication.expect("creation was published"))
            .expect("create")
            .apply(&draining)
            .expect("drain")
            .apply(&removed)
            .expect("remove");
        assert!(after.entry(&a).is_none());
    }

    #[test]
    fn a_claimed_branch_keeps_its_incarnation_and_evicts_only_this_partitions_lru() {
        let mut owner = ParametrizerPartition::new(
            subject(),
            NonZeroUsize::new(2).expect("positive limit"),
            std::time::Duration::from_secs(60),
            Vec::new(),
            tenant_order(),
        );
        let a = tenant("A");
        let b = tenant("B");
        let c = tenant("C");
        owner.place(ordered(&a), at(1));
        owner.place(ordered(&b), at(2));
        let publication = owner.admit_claimed(ordered(&c), at(3), 100, Unit::SINGLE);
        assert_eq!(publication.changes[0].kind, BranchDecisionKind::Remove);
        assert_eq!(publication.changes[1].kind, BranchDecisionKind::Create);
        assert!(!owner.registry.contains_key(&a));
        assert!(owner.registry.contains_key(&b));
        assert_eq!(owner.registry.incarnation_of(&c), Some(100));
        assert_eq!(
            owner.table.entry(&c).and_then(|entry| entry.pending_forget),
            Some(Unit::SINGLE)
        );
    }

    /// While the partition count changes, a key's branch counts as held while any published view
    /// of the current or the previous count holds it, as removed once every such view is known and
    /// none does, and as unknown while one of those views is missing.
    #[test]
    fn a_moving_key_is_held_while_any_view_of_either_partition_count_holds_it() {
        let runtime = Runtime::default();
        let subject = subject();
        let owner = ClusterNodeName::parse("node-1").expect("valid owner");
        let partitioning = |count| {
            RelayPartitioning::of_partitions(nervix_models::ResolvedParametrizerPartitions::Direct(
                std::num::NonZeroU16::new(count).expect("a positive partition count"),
            ))
        };
        // Growing from two partitions to three: the views of units 0, 1 and 2 decide.
        let transition = UnitPartitionTransition {
            parametrizer: subject.parametrizer.clone(),
            epoch: subject.epoch,
            current: partitioning(3),
            previous: partitioning(2),
            unit: Unit::partition(2),
        };
        let holds = |key: &BranchKey| {
            runtime.branch_partition_views_hold_key(
                &subject.domain,
                &subject.parametrizer,
                &transition,
                key,
            )
        };
        let holds_incarnation = |key: &BranchKey, incarnation| {
            runtime.branch_partition_views_hold_incarnation(
                &subject.domain,
                &subject.parametrizer,
                &transition,
                key,
                incarnation,
            )
        };
        let install = |unit, branches: Vec<(BranchKey, u64)>| {
            runtime.install_test_branch_partition(
                &subject.domain,
                &subject.parametrizer,
                unit,
                owner.clone(),
                branches,
            )
        };
        let first = install(Unit::partition(0), vec![(tenant("acme"), 1)]);
        let _second = install(Unit::partition(1), vec![(tenant("beta"), 2)]);
        assert_eq!(
            holds(&tenant("acme")),
            Some(true),
            "one view holding the key is enough"
        );
        assert_eq!(
            holds(&tenant("gamma")),
            None,
            "while a view is missing, a key no known view holds may still be held"
        );

        let _third = install(Unit::partition(2), Vec::new());
        assert_eq!(holds(&tenant("gamma")), Some(false));
        first.publish(2, [(tenant("acme"), 1, BranchDecisionKind::Remove)]);
        assert_eq!(
            holds(&tenant("acme")),
            Some(false),
            "a removed key is held by no view of either count"
        );
        assert_eq!(holds_incarnation(&tenant("beta"), 2), Some(true));
        assert_eq!(
            holds_incarnation(&tenant("beta"), 1),
            Some(false),
            "a view holding another incarnation does not hold this one"
        );
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests {
    use meticulous::ResultExt as _;

    use super::{
        tests::{at, ordered, subject, tenant},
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
                        tenant_order(),
                    );
                    let first = owner.place(ordered(&a), at(1));
                    let old = first.incarnation;
                    let service = ParametrizerPartitionService::new(
                        subject(),
                        Some(owner),
                        ClusterNodeName::parse("node-1").expect("valid owner"),
                        RelayPartitioning::Whole,
                        tenant_order(),
                        1,
                    );
                    let writer = service.clone();
                    let b_writer = b.clone();
                    let a_report = a.clone();
                    let publishing = nervix_primitives::task::spawn(async move {
                        let mut guard = writer.owner.lock().await;
                        let owner = guard.as_mut().expect("this node owns the partition");
                        let placed = owner.place(ordered(&b_writer), at(2));
                        writer.publish_own(
                            owner,
                            &placed.publication.expect("capacity changes the table"),
                        );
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
