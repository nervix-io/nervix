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

use std::{
    collections::{BTreeSet, VecDeque},
    num::NonZeroUsize,
};

mod confirmation;
pub(super) mod copy_home;
#[cfg(test)]
mod counted_ahead_tests;
mod counted_view;
mod expiry;
#[cfg(test)]
pub(super) mod followed_nodes_tests;
#[cfg(test)]
pub(super) mod follower_tests;
mod followers;
mod install;
mod installed;
mod lifecycle_offers;
mod linked_branches;
mod maintenance;
#[cfg(test)]
mod named_branch_tests;
mod owed_forgets;
#[cfg(test)]
mod owned_view_tests;
#[cfg(test)]
mod paused_takeover_tests;
mod planned_move;
mod publication;
mod reader_notices;
#[cfg(test)]
mod replica_confirmation_tests;
mod requests;
mod service_restore;
#[cfg(test)]
mod service_restore_tests;
mod table;
#[cfg(test)]
mod table_tests;
mod takeover_questions;
#[cfg(test)]
mod test_fixtures;
mod transition;
#[cfg(all(test, feature = "shuttle"))]
mod transition_shuttle_tests;
#[cfg(test)]
pub(super) mod transition_tests;
#[cfg(test)]
mod unfollowed_node_tests;
mod walk;

use arch_into::ArchInto as _;
#[cfg(test)]
use counted_view::BranchViewEntry;
pub(super) use counted_view::FormerViews;
#[cfg(feature = "benchmarks")]
pub(super) use counted_view::UnnamedLifetimes;
#[cfg(any(test, feature = "benchmarks"))]
pub(super) use counted_view::ViewCounts;
use counted_view::ViewUpdates;
use error_stack::{Report, ResultExt as _};
#[cfg(feature = "benchmarks")]
pub(super) use expiry::AskedBranch;
use expiry::NamedBranch;
pub(in crate::runtime) use installed::InstalledPartitions;
use meticulous::OptionExt as _;
use nervix_interconnect::{
    AskedStanding, BranchDecisionChange, BranchDecisionKind, BranchExchangeRefusal,
    BranchOwnershipAnswer, BranchOwnershipRequest, BranchOwnershipResponse, BranchPartitionSubject,
    BranchPlaceMode, BranchPublicationRequest, BranchReference, BranchTableEntryWire,
    BranchTablePageRequest, BranchTablePublication, BranchTableStanding, HeldBranchTable,
    PartitionClaimOutcome, PartitionClaimSubject, PartitionReleaseTime, PartitionTransitionAnswer,
    PoolClass, ReleasedBranch, ReleasedKey, RemoteOperationFailure, RemoteOperationSubject,
    RuntimeStateKind,
};
use nervix_models::{
    ClusterNodeName, DomainName, DomainNodeRef, DomainNodeUnitRef, HolderStart, ModelKind,
    ModelName, NodeRef, ParametrizerName, PartitionEpochNumber, Timestamp, Unit,
    parse_duration_text,
};
use nervix_primitives::{
    publication::ArcSwap,
    sync::{Arc, CancellationToken, Mutex, MutexGuard, Notify, StdArc, blocking, watch},
    task::AbortOnDropHandle,
    time::Instant,
};
use nervix_recovery::Reported as _;
use planned_move::{InstalledOwner, OwnerReadiness};
use publication::OwnReading;
pub(super) use table::{BranchTable, BranchTableEntry, BranchTableView, OwnersTable};
#[cfg(test)]
pub(super) use test_fixtures::{TestBranchPartition, tenant_order, test_table_view};
pub(super) use walk::{BranchWalk, WalkedBranch};

use self::{
    confirmation::TableConfirmation,
    followers::{FollowerNews as _, PartitionFollowers},
    owed_forgets::OwedForget,
    transition::OwnerTransition,
};
pub(super) use self::{
    confirmation::{FollowedTables, UnitTables},
    transition::AnnouncedTable,
};
use super::{
    BranchKey, BranchRegistry, BranchSnapshotEntry, CheckpointLineageHandle,
    OwnershipHandoffFreezeState, PersistedRuntimeStateEntry, RelayPartitioning, Runtime,
    branch_key_order::{BranchKeyOrder, OrderedBranchKey},
    branch_lru_state::{BranchLruSnapshotError, StoredTransition, encode_branch_lru_snapshot},
    branch_work::{BranchHold, BranchWork, ViewGeneration, WorkOrigin},
    domain_clock::DomainClockLifecycle,
    partition_claims::{LocatedKey, PartitionClaimError, UnitPartitionTransition},
    partition_holdings::HoldingsTracker,
};
use crate::{
    metrics::BranchEvictionReason,
    registry::{
        BranchLifetimeDecision, BranchLifetimeIntent, BranchPlacementDecision, ExecutionRevision,
        decide_branch_lifetime, decide_branch_placement,
    },
};

/// What a partition, or its unit, that takes a key over asks of the one that holds the key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PartitionClaimStep {
    /// Give the key's branch away and describe its lifetime, which the holder keeps until the
    /// forget.
    Release,
    /// Drop the key, whose lifetime the claimant has stored.
    Forget,
}

/// The only mutable branch registry for one scheduled partition. Its value is unit because the
/// branch's actual runtime parts remain with their follower units until the later migration tasks.
pub(super) struct ParametrizerPartition {
    pub(super) registry: BranchRegistry<BranchKey, ()>,
    pub(super) table: BranchTable,
    pub(super) subject: BranchPartitionSubject,
    pub(super) limit: Option<NonZeroUsize>,
    pub(super) ttl: std::time::Duration,
    /// Every node that hears this owner's decisions before the owner answers anybody: those the
    /// schedule has run a part of the domain's graph, and those whose entry points placed a branch.
    followers: PartitionFollowers,
    /// Which of the branches' nodes this owner asks what they have in motion, and what it knows of
    /// their answers.
    expiry: expiry::BranchExpiry,
    /// The branches that this owner began to drain, or removed, since the nodes whose sessions read
    /// them were told last. One that it gave to another partition is not among them.
    ended: Vec<NamedBranch>,
    /// The history this owner forms its registry in. It is the owner's own, because the owner of an
    /// earlier partition epoch goes on here even after this node took the unit over anew.
    checkpoint_lineage: CheckpointLineageHandle,
    pub(super) last_persisted_lsm: u64,
    /// What became of the last save of this owner's registry, or nothing before the first. The one
    /// a restarted owner began with was offered to no replica since.
    last_save: Option<RegistrySave>,
    /// A changed share, a restored registry or a branch that could not leave yet needs one capacity
    /// pass before its next publication.
    pub(super) limit_needs_trim: bool,
    /// Whether this node has built a later epoch's owner for this partition. Both count the
    /// revisions of the registry on from the same one, so once set, this former owner rests for
    /// new placements, skips TTL expiry, branch-limit eviction, and registry persistence, and
    /// forwards activity reports for known branches to its local `successor`.
    pub(super) has_successor: bool,
    /// Retained handle to the later epoch's partition service on this node while `has_successor`
    /// is set, used to mirror activity reports from late-switching nodes into the successor before
    /// answering. Cleared on rollback.
    pub(super) successor: Option<Arc<ParametrizerPartitionService>>,
    /// Whether this owner replaced an earlier epoch's owner and still waits for cluster activation
    /// to retire the prior epoch. Branch TTL expiry waits until activation so activity waiting at
    /// a late-switching node is not expired before it arrives.
    pub(super) awaiting_activation: bool,
    /// Domain time at which cluster activation retired this owner's prior epoch. No branch expires
    /// before a full TTL has elapsed from this floor, giving activity carried across a late node's
    /// swap a full window to refresh its branch.
    pub(super) activation_floor: Option<Timestamp>,
    /// This owner's part in its parametrizer's partition transition, until the transition retires.
    transition: Option<OwnerTransition>,
    /// Retained memory of the partition's live branch registry and published table entries,
    /// counted on `HeldMemoryHolder::Branches`.
    held_branches: Option<nervix_execution::HeldBytes>,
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
    /// The partitions that have copies of it, where the one that released it has the newest.
    copies: LocatedKey,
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

    /// Whether another partition has yet to forget the branch of `key`, which this owner took over.
    /// The branch's entry is all that remembers to ask, so the branch neither expires nor makes room
    /// for another one until then. Nothing has to be asked any more once the transition retired.
    fn owes_forget(&self, key: &BranchKey) -> bool {
        self.transition.is_some() && self.table.owed_forget(key).is_some()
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

    /// How many of [`Self::active_branches`] there are, without walking them.
    fn active_count(&self) -> usize {
        self.registry
            .len()
            .checked_sub(self.table.released())
            .verified("every branch of the table is one of the registry")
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
        self.table.remove(key);
        self.ended.push(NamedBranch {
            key: key.clone(),
            incarnation,
        });
        self.sync_held_branches();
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
            && self
                .limit
                .is_some_and(|limit| self.registry.len() >= limit.get())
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

    /// An owner that holds no branch yet. Its table keeps the parametrizer's keys in `order`, and it
    /// forms its registry in the history `checkpoint_lineage`.
    pub(super) fn new(
        subject: BranchPartitionSubject,
        limit: Option<NonZeroUsize>,
        ttl: std::time::Duration,
        followers: Vec<ClusterNodeName>,
        order: BranchKeyOrder,
        checkpoint_lineage: CheckpointLineageHandle,
    ) -> Self {
        Self {
            registry: BranchRegistry::new(),
            table: BranchTable::empty(order),
            subject,
            limit,
            ttl,
            expiry: expiry::BranchExpiry::new(&followers),
            ended: Vec::new(),
            followers: PartitionFollowers::new(followers),
            checkpoint_lineage,
            last_persisted_lsm: 0,
            last_save: None,
            limit_needs_trim: false,
            has_successor: false,
            successor: None,
            awaiting_activation: false,
            activation_floor: None,
            transition: None,
            held_branches: None,
        }
    }

    /// Attaches the node's `branches` held-memory line so this partition's live registry and table
    /// entries count toward the node's held-memory total.
    pub(super) fn attach_held_memory(&mut self, line: &nervix_execution::HeldLine) {
        self.held_branches = Some(line.hold(self.retained_branch_bytes()));
    }

    fn retained_branch_bytes(&self) -> u64 {
        // Each live branch occupies one entry in the LRU registry plus one entry in the published
        // BranchTable (key + incarnation + ordering/index bookkeeping).
        let per_branch = std::mem::size_of::<BranchKey>()
            .checked_mul(2)
            .assured("constant struct sizes of one partition branch entry fit in usize")
            .checked_add(128)
            .assured("constant struct sizes of one partition branch entry fit in usize");
        self.registry
            .len()
            .checked_mul(per_branch)
            .assured("live branch registry memory fits in usize")
            .arch_into()
    }

    pub(super) fn sync_held_branches(&mut self) {
        if self.held_branches.is_none() {
            return;
        }
        let bytes = self.retained_branch_bytes();
        if let Some(held) = self.held_branches.as_mut()
            && held.bytes() != bytes
        {
            held.resize(bytes);
        }
    }

    /// The partition transition this owner takes part in, which each checkpoint of its registry
    /// names.
    fn transition_epoch(&self) -> Option<PartitionEpochNumber> {
        let transition = self.transition.as_ref()?;
        Some(transition.unit.epoch)
    }

    /// Gives the registry as it stands a revision of its own, which no checkpoint of it has yet.
    ///
    /// Whatever changes something that a checkpoint says does this, also where no branch changed:
    /// `branch_lru_snapshot` says why every copy of one revision has to be the same.
    fn renew_registry(&mut self) {
        let revision = self.registry.next_incarnation();
        self.registry.set_version(revision);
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
        // A claim takes a key over into the registry, which is one state of the whole partition,
        // and stores no copy for the key alone.
        let transition = self.transition_epoch().map(StoredTransition::during);
        let payload = encode_branch_lru_snapshot(&entries, transition)
            .change_context(BranchOwnershipError::Encode)?;
        Ok(PersistedRuntimeStateEntry {
            lineage: self.checkpoint_lineage.current(),
            lsm: self.registry.version(),
            payload,
        })
    }

    /// Restore one lifetime directly into the partition owner's registry and published table.
    /// [`Self::finish_restore`] follows the checkpoint's final entry.
    fn restore_entry(
        &mut self,
        key: OrderedBranchKey,
        last_ingestion: Timestamp,
        incarnation: u64,
    ) {
        self.limit_needs_trim = self.limit.is_some();
        self.registry
            .insert_restored(key.key().clone(), last_ingestion, incarnation, ());
        self.table.admit(key, incarnation, None);
        self.sync_held_branches();
    }

    /// Install the revision of a checkpoint whose every branch has been restored.
    fn finish_restore(&mut self, version: u64) {
        self.registry.settle_restored_order();
        self.registry.set_version(version);
        self.table.version = version;
    }

    fn is_living(&self, key: &BranchKey) -> bool {
        self.table.entry(key).is_none_or(|entry| entry.is_living())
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
        let limit = self.limit?;
        let excess = self.active_count().checked_sub(limit.get())?;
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
                && !(in_transition && table.owed_forget(key).is_some())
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
                    .remove(&key)
                    .verified("the retired branch has one published table entry")
                    .incarnation;
                let branch = NamedBranch { key, incarnation };
                let removal = branch.change(BranchDecisionKind::Remove);
                self.ended.push(branch);
                removal
            })
            .collect();
        self.refresh_holdings();
        self.sync_held_branches();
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
        if let Some(transition) = self.transition.as_mut() {
            transition.confirm(&key);
        }
        let limit = self.limit.verified(
            "only a partition with a branch share places branches; holding units reject place \
             requests",
        );
        let active = self.active_count();
        // A present key is always kept, and a new key below the limit retires no other.
        let candidate = if present || active < limit.get() {
            None
        } else {
            self.active_branches().next()
        };
        match decide_branch_placement(present, active, limit, candidate) {
            BranchPlacementDecision::Keep => {
                self.refresh_activity(&key, accepted_at);
                let incarnation = self
                    .registry
                    .incarnation_of(&key)
                    .verified("the branch found by the decision remains in this registry");
                let publication = origin_changed.then(|| {
                    self.table.replace_key(ordered);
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
                if let Some(transition) = &self.transition {
                    transition.number_next_branch(&mut self.registry);
                }
                self.registry.insert_changed(key.clone(), accepted_at, ());
                let incarnation = self
                    .registry
                    .incarnation_of(&key)
                    .verified("the branch was inserted into this registry");
                self.table.admit(ordered, incarnation, None);
                self.sync_held_branches();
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

    /// Install the holder's exact lifetime before any of `holders`, the partitions that have a copy,
    /// has to forget it, in the order they will be asked. A key still held outside its new place
    /// counts toward its holder's share until it moves or leaves.
    fn admit_claimed(
        &mut self,
        ordered: OrderedBranchKey,
        last_activity: Timestamp,
        incarnation: u64,
        holders: Vec<Unit>,
    ) -> BranchTablePublication {
        let limit = self.limit.verified(
            "only a partition with a branch share claims branches; holding units take no keys",
        );
        let key = ordered.key().clone();
        let retire = if self.active_count() < limit.get() {
            None
        } else {
            self.active_branches().next().cloned()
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
        let owed = OwedForget {
            holders,
            since: self.registry.version(),
        };
        self.table.admit(ordered, incarnation, Some(Arc::new(owed)));
        self.sync_held_branches();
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
            let ordered = self
                .table
                .ordered(key.clone())
                .verified("the registry holds an equal key, which this table's order describes");
            self.table.replace_key(ordered);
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

    /// Gives the branch of `key` to the partition `claimant`, which asks for it, and keeps it here,
    /// released, until the claimant has it forgotten. A repeated release has the same answer.
    ///
    /// Only a branch held outside its place is given away, so an owner in no transition gives none.
    /// Input may have confirmed an inherited key here since the claimant found it. The branch is this
    /// partition's own by then, and the claimant hears what it would have heard had it looked later:
    /// nothing is held for it. So a released branch always counts as one to move, and the transition
    /// waits until it is gone.
    ///
    /// A branch goes on in one partition only. A producer that hands records of one inherited key to
    /// several external partitions can have a second partition ask for the branch while this one
    /// still has a copy for the first. It hears who has the branch.
    fn release(
        &mut self,
        key: &BranchKey,
        claimant: Unit,
    ) -> (PartitionClaimOutcome, Option<BranchTablePublication>) {
        let Some(start) = self.transition.as_ref().map(OwnerTransition::start) else {
            return (PartitionClaimOutcome::NotHeld, None);
        };
        let (Some(incarnation), Some(idle_since)) = (
            self.registry.incarnation_of(key),
            self.registry.idle_since(key),
        ) else {
            return (PartitionClaimOutcome::NotHeld, None);
        };
        if let Some(given_to) = self.given_to(key)
            && given_to != claimant
        {
            return (PartitionClaimOutcome::GivenTo(given_to), None);
        }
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
        let outcome = PartitionClaimOutcome::Released {
            key: ReleasedKey::Branch(ReleasedBranch {
                incarnation,
                last_activity: idle_since,
                checkpoints: Vec::new(),
            }),
            start,
        };
        self.owes_no_forget_to(claimant, key);
        if let Some(transition) = self.transition.as_mut() {
            transition.give_to(claimant, key);
        }
        if decision == BranchLifetimeDecision::Keep {
            return (outcome, None);
        }
        self.table.release(key);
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
        self.table.remove(key);
        self.sync_held_branches();
        Some(self.publish_changes(vec![BranchDecisionChange {
            key: BranchKey::to_remote_key(&Some(key.clone())),
            incarnation,
            kind: BranchDecisionKind::Remove,
        }]))
    }
}

/// Bounds the per-parametrizer ring of recently removed branch keys before a lagging subscriber
/// falls back to one linear reconciliation pass over its retained branches.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "bounds the per-parametrizer recent-removal ring before falling back to a full \
                  reconciliation scan"
    )
)]
const PARAMETRIZER_CHANGE_RING_CAPACITY: usize = 256;

/// One incremental branch-removal event recorded in a parametrizer's bounded recent-change ring.
#[derive(Clone, Debug)]
struct ParametrizerBranchChangeEntry {
    seq: u64,
    key: BranchKey,
}

/// Bounded log of branch-removal and partition-replacement events shared across all partitions of
/// one parametrizer on this node.
#[derive(Clone, Debug, Default)]
struct ParametrizerChangeLog {
    next_seq: u64,
    rescan_seq: u64,
    recent: VecDeque<ParametrizerBranchChangeEntry>,
}

impl ParametrizerChangeLog {
    fn record_removed(&mut self, key: BranchKey) {
        self.next_seq = self
            .next_seq
            .checked_add(1)
            .assured("a parametrizer records fewer than 2^64 branch changes");
        if self.recent.len() == PARAMETRIZER_CHANGE_RING_CAPACITY {
            self.recent.pop_front();
        }
        self.recent.push_back(ParametrizerBranchChangeEntry {
            seq: self.next_seq,
            key,
        });
    }

    fn record_rescan(&mut self) {
        self.next_seq = self
            .next_seq
            .checked_add(1)
            .assured("a parametrizer records fewer than 2^64 branch changes");
        self.rescan_seq = self.next_seq;
        self.recent.clear();
    }
}

/// What a parametrizer-wide change subscription delivers to an entry-point route.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum ParametrizerBranchChange {
    /// One branch was removed or released from its partition's view.
    Removed(BranchKey),
    /// A partition service was installed, replaced, or withdrawn, a whole table replaced a
    /// partition view, or more removals happened since this subscriber's last wakeup than the
    /// bounded ring holds; reconcile all retained branches against the current views.
    Rescan,
}

/// Node-local change feed shared by every partition service of one parametrizer.
///
/// Entry-point routes subscribe once to this feed rather than to a single partition service's
/// `watch::Receiver`, so removals reach the route across any number of partitions, any number of
/// ingestor instances, and any owner failover, planned move, or partition epoch replacement.
pub(in crate::runtime) struct ParametrizerBranchChanges {
    log: watch::Sender<ParametrizerChangeLog>,
}

impl Default for ParametrizerBranchChanges {
    fn default() -> Self {
        Self::new()
    }
}

impl ParametrizerBranchChanges {
    pub(super) fn new() -> Self {
        Self {
            log: watch::channel(ParametrizerChangeLog::default()).0,
        }
    }

    pub(super) fn subscribe(&self) -> ParametrizerBranchChangesReceiver {
        let rx = self.log.subscribe();
        let cursor = rx.borrow().next_seq;
        ParametrizerBranchChangesReceiver { rx, cursor }
    }

    /// Records every `Remove` or `Release` entry from `changes` into the recent-change ring,
    /// falling back to a rescan if a key fails to decode. Returns whether any removal or release
    /// was found.
    pub(super) fn announce_publication_removals(&self, changes: &[BranchDecisionChange]) -> bool {
        let has_removal = changes.iter().any(|change| {
            matches!(
                change.kind,
                BranchDecisionKind::Remove | BranchDecisionKind::Release
            )
        });
        if !has_removal {
            return false;
        }
        self.log.send_modify(|log| {
            for change in changes {
                if !matches!(
                    change.kind,
                    BranchDecisionKind::Remove | BranchDecisionKind::Release
                ) {
                    continue;
                }
                match BranchKey::from_remote_key(change.key.clone()) {
                    Ok(Some(key)) => log.record_removed(key),
                    Ok(None) | Err(_) => log.record_rescan(),
                }
            }
        });
        true
    }

    /// Announces that a partition's service or whole table view changed, so subscribers must
    /// reconcile their retained branches against the current installed views.
    pub(super) fn announce_rescan(&self) {
        self.log.send_modify(ParametrizerChangeLog::record_rescan);
    }
}

/// Cancel-safe receiver for [`ParametrizerBranchChanges`].
pub(super) struct ParametrizerBranchChangesReceiver {
    rx: watch::Receiver<ParametrizerChangeLog>,
    cursor: u64,
}

impl ParametrizerBranchChangesReceiver {
    fn take_pending(&mut self) -> Option<ParametrizerBranchChange> {
        let log = self.rx.borrow_and_update();
        if log.next_seq <= self.cursor {
            return None;
        }
        if log.rescan_seq > self.cursor {
            self.cursor = log.next_seq;
            return Some(ParametrizerBranchChange::Rescan);
        }
        let Some(oldest_seq) = log.recent.front().map(|entry| entry.seq) else {
            self.cursor = log.next_seq;
            return Some(ParametrizerBranchChange::Rescan);
        };
        let next_expected = self
            .cursor
            .checked_add(1)
            .assured("a parametrizer records fewer than 2^64 branch changes");
        if oldest_seq > next_expected {
            self.cursor = log.next_seq;
            return Some(ParametrizerBranchChange::Rescan);
        }
        let offset = usize::try_from(next_expected - oldest_seq)
            .ok()
            .assured("ring offset fits within PARAMETRIZER_CHANGE_RING_CAPACITY");
        match log.recent.get(offset) {
            Some(entry) if entry.seq == next_expected => {
                self.cursor = entry.seq;
                Some(ParametrizerBranchChange::Removed(entry.key.clone()))
            }
            _ => {
                self.cursor = log.next_seq;
                Some(ParametrizerBranchChange::Rescan)
            }
        }
    }

    pub(super) async fn next_change(&mut self) -> ParametrizerBranchChange {
        loop {
            if let Some(change) = self.take_pending() {
                return change;
            }
            if self.rx.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }
}

/// A node's one view of a partition, and its owner state only when the schedule places the
/// partition here. Tokio's mutex admits place requests in their arrival order.
pub(super) struct ParametrizerPartitionService {
    pub(super) subject: BranchPartitionSubject,
    scheduled_owner: ClusterNodeName,
    /// Whether this node decides the partition, rather than follow its scheduled owner. Its view
    /// holds the owner's table as it is then.
    decides_here: bool,
    /// What a follower's node asked the owner about the table it follows.
    confirmation: TableConfirmation,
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
    /// The version of the last table that took a branch from its followers, or replaced the whole
    /// view. Each follower then compares everything it holds with the view.
    changed: watch::Sender<u64>,
    /// The version of the last table that began to drain a branch. Only what makes something in its
    /// branches by itself follows it: every other part finishes what it holds as before.
    drains: watch::Sender<u64>,
    /// Shared across all partitions of this parametrizer on this node so entry-point routes hear
    /// every removal, view replacement, and service replacement regardless of partition or unit.
    pub(super) parametrizer_changes: Arc<ParametrizerBranchChanges>,
    /// How many branches the published table has created, a claimed key's included. The owner's
    /// offers of its registry follow it.
    created: watch::Sender<u64>,
    /// The newest revision of the registry that a forget waits for the partition's replicas to
    /// confirm. The owner's maintenance goes on with those forgets once they did.
    withheld: watch::Sender<u64>,
    /// Asks the owner's maintenance to look for keys that another partition still has for this one.
    takeovers: watch::Sender<()>,
    maintenance: blocking::Mutex<Option<AbortOnDropHandle<()>>>,
    /// The freeze of the partition's unit on this node. It outlives the service, so an owner that
    /// was built or put back while a move holds a copy of its registry rests as well.
    freeze: Arc<OwnershipHandoffFreezeState>,
}

/// What a partition's service continues on this node: the keys that can move to or from the
/// partition, the service it is installed in place of, and the freeze of the partition's unit.
pub(super) struct ServiceOrigin<'a> {
    pub(super) partitioning: RelayPartitioning,
    pub(super) transition: Option<UnitPartitionTransition>,
    pub(super) replaced: Option<&'a ParametrizerPartitionService>,
    pub(super) former: FormerViews,
    pub(super) freeze: Arc<OwnershipHandoffFreezeState>,
    pub(super) parametrizer_changes: Arc<ParametrizerBranchChanges>,
}

impl Default for ServiceOrigin<'_> {
    fn default() -> Self {
        Self {
            partitioning: RelayPartitioning::Whole,
            transition: None,
            replaced: None,
            former: FormerViews::default(),
            freeze: Arc::default(),
            parametrizer_changes: Arc::default(),
        }
    }
}

impl ParametrizerPartitionService {
    pub(super) fn new(
        subject: BranchPartitionSubject,
        owner: Option<ParametrizerPartition>,
        scheduled_owner: ClusterNodeName,
        order: BranchKeyOrder,
        generation: u64,
        clock: DomainClockLifecycle,
        origin: ServiceOrigin<'_>,
    ) -> Arc<Self> {
        let ServiceOrigin {
            partitioning,
            transition,
            replaced,
            former,
            freeze,
            parametrizer_changes,
        } = origin;
        // A follower has no authoritative table until the owner sends a full publication or
        // answers a query. An empty starting view must not authorize removing retained
        // branch state after a schedule handoff.
        let view = match replaced {
            Some(replaced) => replaced.begin_next(&subject, order, ViewGeneration(generation)),
            None => BranchTableView::empty(order),
        };
        let mut service = Self {
            subject,
            scheduled_owner,
            decides_here: owner.is_some(),
            confirmation: TableConfirmation::new(),
            partitioning,
            generation,
            claims: Mutex::new(()),
            owner: Mutex::new(None),
            view: ArcSwap::from(StdArc::new(view)),
            view_updates: ViewUpdates::new(),
            transition,
            clock,
            finished: Arc::new(Notify::new()),
            changed: watch::channel(0).0,
            drains: watch::channel(0).0,
            parametrizer_changes,
            created: watch::channel(0).0,
            withheld: watch::channel(0).0,
            takeovers: watch::channel(()).0,
            maintenance: blocking::Mutex::new(None),
            freeze,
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

    /// This node's view of the partition, once it shows a table of the scheduled owner.
    fn followed_view(&self) -> Option<StdArc<BranchTableView>> {
        let view = self.view.load_full();
        (view.owner.as_ref() == Some(&self.scheduled_owner)).then_some(view)
    }

    /// Whether this service still stands for `subject` under the same owner.
    fn stands_for(
        &self,
        subject: &BranchPartitionSubject,
        scheduled_owner: &ClusterNodeName,
    ) -> bool {
        self.subject == *subject && self.scheduled_owner == *scheduled_owner
    }

    /// `key` in the order of this partition's table, or nothing when its parametrizer declares other
    /// key fields here.
    fn ordered(&self, key: BranchKey) -> Option<OrderedBranchKey> {
        self.view.load().branches.order().ordered(key)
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
    /// it. A view that holds no table of the scheduled owner, holds it at another revision than the
    /// one the change follows, or was given up stays as it is.
    pub(super) fn publish(
        &self,
        publication: &BranchTablePublication,
        former: &FormerViews,
    ) -> bool {
        if publication.subject != self.subject {
            return false;
        }
        {
            let Some(_updating) = self.view_updates.begin() else {
                return false;
            };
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
        self.announce(publication);
        true
    }

    /// Tell whoever waits for the decision `publication`, which this node's view already shows.
    fn announce(&self, publication: &BranchTablePublication) {
        // Only a removal or a release can make a follower's retained handle stale. A create
        // already answers its waiting entry point; waking every follower to scan all its handles
        // would make admitting many distinct keys quadratic.
        if self
            .parametrizer_changes
            .announce_publication_removals(&publication.changes)
        {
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
    }

    /// Wake whoever retains a branch of this node's view, to look whether the view still names it.
    fn announce_view(&self) {
        self.changed.send_replace(self.view.load().version);
        self.parametrizer_changes.announce_rescan();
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

    /// Replace this node's view by the owner's whole table `followed`, unless the view holds a later
    /// one of the same owner, or was given up.
    fn replace_view(&self, followed: OwnersTable, former: &FormerViews) {
        {
            let Some(_updating) = self.view_updates.begin() else {
                return;
            };
            self.follow_table(&self.view.load_full(), followed, former);
        }
        self.repeat_finished_branches();
        self.announce_view();
    }

    /// Have `current`, this node's view, follow the owner's whole table `followed`, unless it holds
    /// a later one of the same owner. Returns whether it does. The caller holds the update of the
    /// view.
    fn follow_table(
        &self,
        current: &BranchTableView,
        followed: OwnersTable,
        former: &FormerViews,
    ) -> bool {
        let superseded = current.owner.as_ref() == Some(&followed.owner)
            && current.version > followed.table.version;
        if superseded {
            return false;
        }
        self.store_view(current.following(&followed, &self.counts(former)));
        true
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
                let held = missed.entry(key);
                held.map(|held| held.incarnation) != Some(entry.incarnation)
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
    #[error("the partition's owner has yet to send this node its table, or to confirm it")]
    TablePending,
    #[error("the key does not belong to the scheduled parametrizer partition")]
    WrongPartition,
    #[error("the parametrizer's declared limit does not fit this node")]
    InvalidLimit,
    #[error("the parametrizer's declared TTL is invalid")]
    InvalidTtl,
    #[error("the domain has no clock to count a branch's idle time by")]
    Clock,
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
    #[error("the branch ended before it counted the input it was placed for")]
    Ended,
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
    #[error("the move that asked for the partition's registry has ended")]
    MoveEnded,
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

    pub(super) fn parametrizer_branch_changes(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
    ) -> Arc<ParametrizerBranchChanges> {
        let key = (domain.clone(), parametrizer.clone());
        if let Some(existing) = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one short lookup returns the parametrizer's shared change feed and releases the map \
             guard immediately",
            self.inner.parametrizer_branch_changes.get(&key),
        ) {
            return existing.value().clone();
        }
        nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one short entry installs the parametrizer's shared change feed if absent and \
             releases the map guard immediately",
            self.inner
                .parametrizer_branch_changes
                .entry(key)
                .or_insert_with(|| Arc::new(ParametrizerBranchChanges::new())),
        )
        .value()
        .clone()
    }

    pub(super) fn subscribe_parametrizer_branch_changes(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
    ) -> ParametrizerBranchChangesReceiver {
        self.parametrizer_branch_changes(domain, parametrizer)
            .subscribe()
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
        let units = transition.units();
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

    /// Count input for `key`'s living branch, as [`Self::count_entrypoint_input`] does, but by the
    /// last table this node had: for a route that is ending and waits for no owner any more.
    ///
    /// A key whose branch drains or was removed needs a new branch, which only the owner can place.
    pub(super) fn count_input_of_ending_route(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
    ) -> error_stack::Result<BranchHold, BranchOwnershipError> {
        let subject = self.named_partition_subject(domain, parametrizer, key)?;
        let service = self.branch_partition_service(&subject)?;
        match service.count_input_by_last_table(key) {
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
    ///
    /// The owner's table says so as long as this node has it. The wait ends when the node gives the
    /// table back, or another owner has the partition: the owner is asked for a place then.
    async fn wait_for_draining_branch(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
    ) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let Ok(subject) = self.branch_partition_subject(domain, parametrizer, key) else {
                return;
            };
            let Ok(service) = self.branch_partition_service(&subject) else {
                return;
            };
            // Before the look at the view, so that no change of it goes unseen.
            let mut changes = service.changes();
            let Some(branch) = service.draining_branch(key) else {
                return;
            };
            // Another service can take this one's place meanwhile.
            drop(service);
            nervix_primitives::select! {
                () = branch.ends() => return,
                () = branch.lives() => return,
                _ = changes.changed() => {}
            }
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

    /// The incarnation of `key`'s branch that the partition entry points route the key to still has,
    /// draining or not. A partition that gave the branch to the one that claims its key has it no
    /// longer.
    pub(super) fn kept_branch_incarnation(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
    ) -> error_stack::Result<Option<u64>, BranchOwnershipError> {
        let view = self.owners_view(domain, parametrizer, key)?;
        Ok(view.kept(key).map(|entry| entry.incarnation))
    }

    /// The incarnation of `key`'s branch that the partition of a unit in `transition` still has, by
    /// that partition's table of the epoch the unit runs in, as [`Self::kept_branch_incarnation`]
    /// reads the table entry points route by.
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
        Ok(view.kept(key).map(|entry| entry.incarnation))
    }

    /// The lifetime of `key`'s branch that this node's own table says its partition still has,
    /// draining or not. A unit goes by it once it is ending and waits for no owner any more, and for
    /// a batch that a branch counts already. A draining branch still delivers what it has in motion,
    /// so the unit takes what reaches it of that branch.
    pub(super) fn named_branch_incarnation(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
    ) -> error_stack::Result<u64, BranchOwnershipError> {
        let subject = self.named_partition_subject(domain, parametrizer, key)?;
        let view = self.view_of_partition(&subject)?;
        match view.kept(key) {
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

    /// The views in which this node can have counted a branch before the table of `service` named
    /// it.
    fn former_views(&self, service: &ParametrizerPartitionService) -> FormerViews {
        self.views_before(&service.subject, service.transition.as_ref())
    }

    /// The views in which this node can have counted a branch before the table of the partition
    /// `subject` named it. Only a change of the partition count, `transition`, moves a key to
    /// another partition.
    ///
    /// A key can lie in a partition of the previous count. A part this node restores before any
    /// table has come counts in the partition the current count places the key in, though, and
    /// the partition the key still lies in finds that count here. So does a partition's earlier
    /// epoch, which goes on until the cluster has activated the next one, for rows that counted in
    /// the next one's view already.
    fn views_before(
        &self,
        subject: &BranchPartitionSubject,
        transition: Option<&UnitPartitionTransition>,
    ) -> FormerViews {
        let own = partition_key(subject);
        let mut units = BTreeSet::from([subject.unit]);
        if let Some(transition) = transition {
            units.extend(transition.previous.units());
            units.extend(transition.current.units());
        }
        let mut views = Vec::new();
        for unit in units {
            // Whichever epoch is installed for the unit holds the counts of the ones before it.
            let unit = DomainNodeUnitRef::new(own.entity.clone(), unit);
            if let Some(installed) = self.inner.parametrizer_partitions.get(&unit)
                && installed.subject != *subject
            {
                views.push(installed);
            }
        }
        for ((unit, epoch), earlier) in self.inner.previous_parametrizer_partitions.all().iter() {
            if *unit == own && *epoch != subject.epoch {
                views.push(earlier.clone());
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
        if let Some(work) = service.known_work(key, incarnation) {
            return Some(work);
        }
        self.former_views(service).known_work(key, incarnation)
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
    /// installed partition decides about has none. Nor has one that no table on this node names,
    /// when another service takes its partition over at just this moment.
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
        if let Some(work) = self.work_in_partition(&service, key, incarnation) {
            return Some(work);
        }
        if self.branch_is_over(&service, key, incarnation) {
            return service.count_outlived_part(key, incarnation);
        }
        service.count_ahead(key, incarnation, &self.former_views(&service))
    }

    /// Whether this node knows without asking that `key`'s branch of `incarnation` is over, from
    /// its table of the partition behind `service`.
    ///
    /// An owner tells every follower it reaches that a branch exists before anything of the branch
    /// is sent. The table of a follower it does not reach can lack a branch that lives, even one
    /// whose number the table has passed: an owner that started again counts on from the last table
    /// it saved.
    fn branch_is_over(
        &self,
        service: &ParametrizerPartitionService,
        key: &BranchKey,
        incarnation: u64,
    ) -> bool {
        service.table_ends(key, incarnation)
            && (service.decides_here || self.reaches(&service.scheduled_owner))
    }

    /// The count of the branch that rows received from another node belong to: `key`'s branch of
    /// `incarnation`, as the sender knew it. `None` once that lifetime is over: its rows go on
    /// without a count, and the processors ask the partition about their key.
    ///
    /// The rows name the partition `unit` they are addressed to, so a known branch is found in two
    /// published tables, the installed partitions and the partition's view.
    ///
    /// The first rows of a branch can come before the partition's decision to create it, when its
    /// owner did not reach this node with that. The owner's table is read then. If the owner cannot
    /// be reached either, the rows count ahead of the table, and no processor takes them before
    /// the partition has named their branch.
    pub(super) async fn received_branch_work(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
        key: &BranchKey,
        incarnation: u64,
    ) -> Option<BranchWork> {
        let work = self
            .find_received_branch(domain, parametrizer, unit, key, incarnation)
            .await?;
        // A part of a branch that is over keeps its count here until the part's unit ends it.
        if work.is_removed() {
            return None;
        }
        Some(work)
    }

    /// The count this node has of a branch whose rows it received, or begins for them. The branch
    /// can be over.
    async fn find_received_branch(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
        key: &BranchKey,
        incarnation: u64,
    ) -> Option<BranchWork> {
        if let Ok(addressed) = self.installed_partition_service(domain, parametrizer, unit)
            && let Some(work) = self.work_in_partition(&addressed, key, incarnation)
        {
            return Some(work);
        }
        // The sender can have addressed the rows by a partition count this node has left already,
        // or has yet to install.
        if let Some(work) = self.branch_work(domain, parametrizer, key, incarnation) {
            return Some(work);
        }
        loop {
            nervix_primitives::task::consume_budget().await;
            let service = self.partition_to_ask(domain, parametrizer, unit, key)?;
            let known = self.work_in_partition(&service, key, incarnation);
            if known.is_some()
                || self.branch_is_over(&service, key, incarnation)
                || service.names_later_branch(key, incarnation)
            {
                return known;
            }
            let answered = self.refresh_partition_view(&service).await.is_ok();
            let current = self.partition_to_ask(domain, parametrizer, unit, key)?;
            if !Arc::ptr_eq(&service, &current) {
                // This node installed another view of the partition while it asked.
                continue;
            }
            if answered || self.branch_is_over(&service, key, incarnation) {
                return self.work_in_partition(&service, key, incarnation);
            }
            return service.count_ahead(key, incarnation, &self.former_views(&service));
        }
    }

    /// The partition whose owner knows about rows of `key` that name the partition `unit`: that one
    /// if it was installed with a count that places the key in it, or else the one this node's
    /// entry points ask. `None` without the domain's plan, which a teardown removes first: nobody
    /// is asked any more then.
    fn partition_to_ask(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
        key: &BranchKey,
    ) -> Option<Arc<ParametrizerPartitionService>> {
        let planned = self
            .branch_partition_subject(domain, parametrizer, key)
            .ok()?;
        if let Ok(addressed) = self.installed_partition_service(domain, parametrizer, unit)
            && addressed.places(key)
        {
            return Some(addressed);
        }
        self.branch_partition_service(&planned).ok()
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
        self.installed_partition_service(domain, parametrizer, unit)?
            .followed_view()
            .ok_or_else(|| Report::new(BranchOwnershipError::Unavailable))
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
        if let Some(service) = self.installed_service_of_epoch(subject) {
            return Ok(service);
        }
        // During cluster preparation, the previous epoch remains live on peers whose old
        // entry points have not switched yet. Its owner and table remain authoritative for
        // those old requests until activation retires them together.
        let previous = self
            .inner
            .previous_parametrizer_partitions
            .get(&(partition_key(subject), subject.epoch));
        if let Some(service) = previous
            && service.subject == *subject
        {
            return Ok(service);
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
        let service = self
            .inner
            .parametrizer_partitions
            .get(&partition_key(subject))?;
        if service.subject != *subject {
            return None;
        }
        Some(service)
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
        self.refresh_partition_view(&service).await
    }

    /// [`Self::refresh_branch_partition_view`] for the installed partition `unit`, whatever keys
    /// it holds.
    async fn refresh_unit_partition_view(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        let service = self.installed_partition_service(domain, parametrizer, unit)?;
        self.refresh_partition_view(&service).await
    }

    /// Reads the table of the partition's scheduled owner into this node's view of the partition.
    /// That fails if the node installed another view in place of this one meanwhile.
    async fn refresh_partition_view(
        &self,
        service: &ParametrizerPartitionService,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let heard = service.view.load().heard;
            let question = service.confirmation.begin_question();
            let owner = service.scheduled_owner.clone();
            let table = self
                .fetch_branch_partition_table(&service.subject, owner, None)
                .await?;
            let former = self.former_views(service);
            match service.follow_own_reading(heard, question, table, &former) {
                OwnReading::Followed => return Ok(()),
                OwnReading::Outdated => {}
                OwnReading::GivenUp => {
                    return Err(Report::new(BranchOwnershipError::Unavailable));
                }
            }
        }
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
                self.answer_branch_table_page(&request)
                    .map_err(BranchOwnershipError::Refused)
            } else {
                let answered = match expected_version {
                    // The owner told this node to take exactly this table. The connection that a
                    // node had before it was out of reach fails its first page, and another one
                    // carries it.
                    Some(_) => {
                        dispatcher
                            .retry::<BranchTablePageRequest>(&owner)
                            .until_answered(|| dispatcher.request(&owner, request.clone()))
                            .await
                    }
                    None => dispatcher.request(&owner, request).await,
                };
                answered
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
                let service = self.branch_partition_service(subject)?;
                let order = service.view.load().branches.order().clone();
                let table = BranchTable::from_wire(order, page_version, entries)
                    .ok_or_else(|| Report::new(BranchOwnershipError::UnexpectedAnswer))?;
                return Ok(OwnersTable { owner, table });
            }
            version = Some(page_version);
            total = Some(page_total);
        }
    }

    /// The node that decides about the branches of the partition `subject`, as this node's service
    /// of it says.
    pub(super) fn branch_partition_owner(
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

    /// Asks the current owner of the key's partition for the key's branch once.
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

    /// Tells the current owner of the key's partition once that the branch took input.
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
        let Some(service) = self.withdraw_partition_service(key) else {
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
        self.inner
            .parametrizer_branch_changes
            .retain(|(entry_domain, _), _| entry_domain != domain);
    }

    /// Ends this node's partition services of `domain`, and stores nothing of them.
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
                self.retire_parametrizer_partition_service_handle(service.clone(), false)
                    .await;
                service.give_up();
            }
        }
        // Cluster activation ends the window during which another node could still be waiting to
        // switch from an earlier partition epoch. Release deferred TTL expiry on every active
        // successor and anchor one full TTL grace window from activation so activity carried
        // across a late node's swap refreshes its branch before any expiry scan runs.
        if domain.is_none() {
            let active = self
                .inner
                .parametrizer_partitions
                .all()
                .values()
                .cloned()
                .collect::<Vec<_>>();
            for service in active {
                nervix_primitives::task::consume_budget().await;
                let mut guard = service.owner.lock().await;
                if let Some(owner) = guard.as_mut()
                    && owner.awaiting_activation
                {
                    owner.awaiting_activation = false;
                    owner.activation_floor = match self.bind_domain_clock(&owner.subject.domain) {
                        Ok(clock) => match clock.snapshot() {
                            Ok(snapshot) => Some(snapshot.now()),
                            Err(_) => None,
                        },
                        Err(_) => None,
                    };
                }
            }
        }
    }

    /// Takes the key `ordered` over from the partition that may still hold it outside its place, so
    /// that this partition goes on with the key's branch rather than starting the key afresh. The
    /// branch keeps its incarnation and its activity; the acceptance at `accepted_at` of a record
    /// that asks for the key counts as activity too.
    ///
    /// Returns the copies of the branch in other partitions, which the caller then has forgotten.
    /// The branch stays here at least until that is done, so a record that asked for it finds it.
    /// Returns nothing when no other partition holds the key.
    ///
    /// The caller holds the partition's `turn` to claim. The owner is held only to read or change
    /// it, never while another partition answers: that partition may be claiming a key from this
    /// one, and each then answers the other. No move copies the owner during the turn, so an owner
    /// that decides when the claim begins still does when it ends.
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
        ordered: &OrderedBranchKey,
        accepted_at: Option<Timestamp>,
    ) -> Result<Option<Arc<OwedForget>>, RemoteOperationFailure> {
        let key = ordered.key();
        let not_ready = || RemoteOperationFailure::not_ready(subject_failure(&service.subject));
        let transition = {
            let mut installed = match self.partition_owner_readiness(service).await {
                OwnerReadiness::Decides(owner) => owner,
                OwnerReadiness::Rests => return Err(service.resting_refusal()),
                // An installation may have replaced this service while the caller waited for its
                // turn. The service that now decides for the partition claims the key itself.
                OwnerReadiness::NotOwner => return Err(not_ready()),
            };
            let owner = &mut *installed;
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
        self.admit_released_branch(service, owner, ordered, released, accepted_at)
            .await?;
        Ok(owner.table.owed_forget(key).cloned())
    }

    /// Asks the partition that holds `key` outside its place to release it to the partition of
    /// `service`. Returns what it released, or nothing when no other partition holds the key, or
    /// when its branch goes on in a third one. The key then begins a branch of its own here.
    ///
    /// Several partitions can have a copy of an inherited key, and the newest one is asked first.
    /// It can be gone by then, together with the server it was on, and the next newest is what is
    /// left of the branch.
    ///
    /// Only a partition that may hold the key can say that it does not. The schedule keeps it for
    /// as long as the transition is in force, so while this node cannot name its owner, whoever
    /// asks for the key is refused and asks again.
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
        let failed = |error: Report<PartitionClaimError>| service.claim_failure(&error);
        let entity = partition_key(subject).entity.node;
        let mut copies = if transition.needs_key_lookup() {
            self.locate_partition_key(&subject.domain, &entity, transition, key)
                .await
                .map_err(failed)?
        } else {
            let former = transition.previous.unit_of(&Some(key.clone()));
            former.ok().map(LocatedKey::only_in)
        };
        while let Some(located) = copies {
            nervix_primitives::task::consume_budget().await;
            if located.holder != subject.unit {
                let claim = service.claim_from(located.holder);
                let outcome = self
                    .request_partition_release(&claim, key, PartitionReleaseTime::WorkFinished)
                    .await
                    .map_err(failed)?;
                match outcome {
                    PartitionClaimOutcome::NotHeld => {}
                    PartitionClaimOutcome::GivenTo(partition) => {
                        // The branch goes on there, and that partition has every copy of it
                        // forgotten. The key begins a branch of its own here.
                        self.confirm_key_takeover(service, located.holder, partition, key)
                            .await?;
                        return Ok(None);
                    }
                    PartitionClaimOutcome::Released {
                        key: ReleasedKey::Branch(branch),
                        ..
                    } if branch.checkpoints.is_empty() => {
                        return Ok(Some(ReleasedFromPartition {
                            copies: located,
                            branch,
                        }));
                    }
                    PartitionClaimOutcome::Released { .. } => {
                        return Err(RemoteOperationFailure::rejected(subject_failure(subject)));
                    }
                }
            }
            copies = located.without_newest();
        }
        Ok(None)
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
        ordered: &OrderedBranchKey,
        released: ReleasedFromPartition,
        accepted_at: Option<Timestamp>,
    ) -> Result<(), RemoteOperationFailure> {
        let _backup_publication = self.backup_publication(&owner.subject.domain);
        let last_activity = match accepted_at {
            Some(accepted_at) => released.branch.last_activity.max(accepted_at),
            None => released.branch.last_activity,
        };
        let publication = owner.admit_claimed(
            ordered.clone(),
            last_activity,
            released.branch.incarnation,
            released.copies.into_forget_order(service.subject.unit),
        );
        if accepted_at.is_none()
            && let Some(transition) = owner.transition.as_mut()
        {
            transition.claimed_from_catalog(ordered.key());
        }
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

    /// Keep a moved key durable at its old owner until the claimant and its replicas have stored
    /// their lifecycle checkpoints. Repeated release and forget requests have the same answer.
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
        let (Some(key), Some(partition)) = (key, subject.held_partition()) else {
            return Err(RemoteOperationFailure::rejected(failure_subject));
        };
        let service = self
            .branch_partition_service(&partition)
            .map_err(|_| RemoteOperationFailure::not_ready(failure_subject.clone()))?;
        let mut installed = match self.partition_owner_readiness(&service).await {
            OwnerReadiness::Decides(owner) => owner,
            OwnerReadiness::Rests => return Err(service.resting_refusal()),
            OwnerReadiness::NotOwner => {
                return Err(RemoteOperationFailure::not_ready(failure_subject));
            }
        };
        let owner = &mut *installed;
        if subject.holder == subject.claimant {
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
        if transition.unit.epoch != subject.epoch || !owner.may_give(&key, subject.claimant) {
            return Err(RemoteOperationFailure::not_ready(failure_subject));
        }
        match step {
            PartitionClaimStep::Release => {
                let _backup_publication = self.backup_publication_after_cuts(&subject.domain).await;
                let (outcome, change) = owner.release(&key, subject.claimant);
                // A released branch is stored even when this release changes nothing, since the one
                // that did may have failed to store it.
                if matches!(outcome, PartitionClaimOutcome::Released { .. })
                    || !service.claim_steps_are_settled(owner, self)
                {
                    self.settle_claim_step(&service, owner, change.as_ref())
                        .await?;
                }
                Ok(PartitionTransitionAnswer::Claim(outcome))
            }
            PartitionClaimStep::Forget => {
                self.forget_moved_key(&service, owner, &key).await?;
                Ok(PartitionTransitionAnswer::Forgotten)
            }
        }
    }

    /// Store the registry of `owner` and offer it to the partition's replicas, unless it is stored as
    /// it stands. `owner` itself says which history it forms the registry in, and nothing is stored of
    /// one that another owner on this node has gone on from.
    fn persist_partition_registry(
        &self,
        owner: &mut ParametrizerPartition,
    ) -> error_stack::Result<RegistrySave, BranchOwnershipError> {
        if owner.has_successor {
            owner.last_save = Some(RegistrySave::Superseded);
            return Ok(RegistrySave::Superseded);
        }
        let lsm = owner.registry.version();
        if lsm <= owner.last_persisted_lsm {
            return Ok(RegistrySave::Stored);
        }
        let mut placement = self
            .partition_registry_placement(&owner.subject)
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
        owner.last_save = Some(saved);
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
