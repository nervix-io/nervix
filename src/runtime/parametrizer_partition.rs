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
#[cfg(test)]
pub(super) mod follower_tests;
mod followers;
mod install;
mod lifecycle_offers;
mod linked_branches;
mod maintenance;
#[cfg(test)]
mod named_branch_tests;
#[cfg(test)]
mod owned_view_tests;
#[cfg(test)]
mod paused_takeover_tests;
mod planned_move;
mod prior_claims;
mod publication;
mod requests;
mod service_restore;
#[cfg(test)]
mod service_restore_tests;
mod table;
#[cfg(test)]
mod table_tests;
mod transition;
#[cfg(all(test, feature = "shuttle"))]
mod transition_shuttle_tests;
#[cfg(test)]
pub(super) mod transition_tests;
mod walk;

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_interconnect::{
    BranchActivitySource, BranchDecisionChange, BranchDecisionKind, BranchExchangeRefusal,
    BranchOwnershipAnswer, BranchOwnershipRequest, BranchOwnershipResponse, BranchPartitionSubject,
    BranchPlaceMode, BranchPublicationRequest, BranchTableEntryWire, BranchTablePageRequest,
    BranchTablePublication, HeldBranchTable, PartitionClaimOutcome, PartitionClaimSubject,
    PartitionReleaseTime, PartitionTransitionAnswer, PoolClass, ReleasedBranch, ReleasedKey,
    RemoteOperationFailure, RemoteOperationSubject, RuntimeStateKind,
};
use nervix_models::{
    ClusterNodeName, DomainName, DomainNodeRef, DomainNodeUnitRef, HolderStart, ModelKind,
    ModelName, NodeRef, ParametrizerName, PartitionEpochNumber, Timestamp, Unit,
    parse_duration_text,
};
use nervix_primitives::{
    publication::ArcSwap,
    sync::{Arc, Mutex, MutexGuard, StdArc, blocking, watch},
    task::AbortOnDropHandle,
    time::Instant,
};
use nervix_recovery::Reported as _;
use planned_move::{InstalledOwner, OwnerReadiness};
pub(super) use planned_move::{PartitionMove, PartitionMoveWait};
pub(super) use table::{BranchTable, BranchTableEntry, BranchTableView};
pub(super) use walk::{BranchWalk, WalkedBranch};

use self::{
    confirmation::TableConfirmation, followers::PartitionFollowers, transition::OwnerTransition,
};
pub(super) use self::{
    confirmation::{FollowedTables, UnitTables},
    prior_claims::{PriorClaim, TableAtRead, TableBeforeRead},
    transition::{AnnouncedTable, KeyInUse},
};
use super::{
    BranchKey, BranchRegistry, BranchSnapshotEntry, CheckpointLineageHandle,
    OwnershipHandoffFreezeState, PersistedRuntimeStateEntry, RelayPartitioning, Runtime,
    branch_key_order::{BranchKeyOrder, OrderedBranchKey},
    branch_lru_state::{BranchLruSnapshotError, encode_branch_lru_snapshot},
    partition_claims::{ForgetAwaitedBy, ForgetPage, PartitionClaimError, UnitPartitionTransition},
    partition_holdings::HoldingsTracker,
};
use crate::{
    metrics::BranchEvictionReason,
    registry::{
        BranchLifetimeDecision, BranchLifetimeIntent, BranchPlacementDecision, ExecutionRevision,
        decide_branch_lifetime, decide_branch_placement,
    },
};

/// What the partition that takes a key over asks of the one that holds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PartitionClaimStep {
    /// Drain the key's branch and describe its lifetime, which the holder keeps until the forget.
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

    /// How many of [`Self::active_branches`] there are, without walking them.
    fn active_count(&self) -> usize {
        self.registry
            .len()
            .checked_sub(self.table.draining())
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

    /// An owner that holds no branch yet. Its table keeps the parametrizer's keys in `order`, and it
    /// forms its registry in the history `checkpoint_lineage`.
    pub(super) fn new(
        subject: BranchPartitionSubject,
        limit: NonZeroUsize,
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
        let excess = self.active_count().checked_sub(self.limit.get())?;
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
        let active = self.active_count();
        // A present key is always kept, and a new key below the limit retires no other.
        let candidate = if present || active < self.limit.get() {
            None
        } else {
            self.active_branches().next()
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
                self.table.admit(ordered, incarnation, None);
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
        ordered: OrderedBranchKey,
        last_activity: Timestamp,
        incarnation: u64,
        holder: Unit,
    ) -> BranchTablePublication {
        let key = ordered.key().clone();
        let retire = if self.active_count() < self.limit.get() {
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
        self.table.admit(ordered, incarnation, Some(holder));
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
        self.table.drain(key);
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
        self.table.remove(key);
        Some(self.publish_changes(vec![BranchDecisionChange {
            key: BranchKey::to_remote_key(&Some(key.clone())),
            incarnation,
            kind: BranchDecisionKind::Remove,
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
            self.table.remove(&key);
            changes.push(BranchDecisionChange {
                key: BranchKey::to_remote_key(&Some(key)),
                incarnation,
                kind: BranchDecisionKind::Remove,
            });
        }
        self.refresh_holdings();
        Some(self.publish_changes(changes))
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
    /// One branch was removed or drained from its partition's view.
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

    /// Records every `Remove` or `Drain` entry from `changes` into the recent-change ring, falling
    /// back to a rescan if a key fails to decode. Returns whether any removal or drain was found.
    pub(super) fn announce_publication_removals(&self, changes: &[BranchDecisionChange]) -> bool {
        let has_removal = changes.iter().any(|change| {
            matches!(
                change.kind,
                BranchDecisionKind::Remove | BranchDecisionKind::Drain
            )
        });
        if !has_removal {
            return false;
        }
        self.log.send_modify(|log| {
            for change in changes {
                if !matches!(
                    change.kind,
                    BranchDecisionKind::Remove | BranchDecisionKind::Drain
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
    /// Whether this node decides the partition, rather than follow its scheduled owner.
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
    changed: watch::Sender<u64>,
    /// Shared across all partitions of this parametrizer on this node so entry-point routes hear
    /// every removal, view replacement, and service replacement regardless of partition or unit.
    pub(super) parametrizer_changes: Arc<ParametrizerBranchChanges>,
    /// How many branches the published table has created, a claimed key's included. The owner's
    /// offers of its registry follow it.
    created: watch::Sender<u64>,
    maintenance: blocking::Mutex<Option<AbortOnDropHandle<()>>>,
    /// The freeze of the partition's unit on this node. It outlives the service, so an owner that
    /// was built or put back while a move holds a copy of its registry rests as well.
    freeze: Arc<OwnershipHandoffFreezeState>,
}

impl ParametrizerPartitionService {
    #[expect(
        clippy::too_many_arguments,
        reason = "constructs one partition service with its immutable identity, owner, view \
                  order, freeze handle, and shared parametrizer change feed"
    )]
    pub(super) fn new(
        subject: BranchPartitionSubject,
        owner: Option<ParametrizerPartition>,
        scheduled_owner: ClusterNodeName,
        partitioning: RelayPartitioning,
        order: BranchKeyOrder,
        generation: u64,
        freeze: Arc<OwnershipHandoffFreezeState>,
        parametrizer_changes: Arc<ParametrizerBranchChanges>,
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
            decides_here: owner.is_some(),
            confirmation: TableConfirmation::new(),
            partitioning,
            generation,
            claims: Mutex::new(()),
            owner: Mutex::new(owner),
            view: ArcSwap::from(StdArc::new(view)),
            changed: watch::channel(version).0,
            parametrizer_changes,
            created: watch::channel(0).0,
            maintenance: blocking::Mutex::new(None),
            freeze,
        })
    }

    pub(super) fn changes(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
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
    /// it. A view that holds no table of the scheduled owner, or holds it at another revision than
    /// the one the change follows, stays as it is.
    pub(super) fn publish(&self, publication: &BranchTablePublication) -> bool {
        if publication.subject != self.subject {
            return false;
        }
        let taken = std::cell::Cell::new(true);
        self.view.rcu(|current| {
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
        if taken.get() {
            self.announce(publication);
        }
        taken.get()
    }

    /// Show this node the table of `owner`, the partition this node owns, once `publication` made
    /// it what it is. Returns whether the view took that decision. A view at another revision than
    /// the one the decision follows has missed one before it, whose registry may not be stored yet,
    /// and stays as it is.
    ///
    /// The view shares the table's branches, so the node keeps each of them once and applies each
    /// decision once.
    pub(super) fn publish_own(
        &self,
        owner: &ParametrizerPartition,
        publication: &BranchTablePublication,
    ) -> bool {
        let leads_on = self.view.load().version == publication.follows
            && owner.table.version == publication.version;
        if leads_on {
            self.replace_view(BranchTableView::of_table(
                &owner.table,
                self.scheduled_owner.clone(),
            ));
            self.announce(publication);
        }
        leads_on
    }

    /// Tell whoever waits for the decision `publication`, which this node's view already shows.
    fn announce(&self, publication: &BranchTablePublication) {
        // Only a removal or drain can make a follower's retained handle stale. A create
        // already answers its waiting entry point; waking every follower to scan all its
        // handles would make admitting many distinct keys quadratic.
        if self
            .parametrizer_changes
            .announce_publication_removals(&publication.changes)
        {
            self.changed.send_replace(self.view.load().version);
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

    /// Put the complete table `view` in the place of this node's view, unless that is a later one
    /// of the same owner. Returns whether it did. The caller announces the view.
    fn replace_view(&self, view: BranchTableView) -> bool {
        let view = StdArc::new(view);
        let taken = std::cell::Cell::new(true);
        self.view.rcu(|current| {
            // As for a change, the answer must describe the final attempt.
            taken.set(current.owner != view.owner || current.version <= view.version);
            if !taken.get() {
                current.clone()
            } else if self.decides_here {
                view.clone()
            } else {
                StdArc::new(BranchTableView::clone(&view).read_beside(current))
            }
        });
        taken.get()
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
                let held = missed.entry(key);
                held.map(|held| held.incarnation) != Some(entry.incarnation)
            })
            .count();
        self.replace_view(BranchTableView::of_table(
            &owner.table,
            self.scheduled_owner.clone(),
        ));
        self.announce_view();
        self.count_created(created);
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
        let view = service.view.load();
        if view.owner.as_ref() != Some(&service.scheduled_owner) {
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
        let view = service.view.load();
        if view.owner.as_ref() != Some(&service.scheduled_owner) {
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
        let key = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                domain.clone(),
                ModelKind::Parametrizer,
                ModelName::from(parametrizer),
            ),
            unit,
        );
        let Some(service) = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one short lookup finds the partition's installed service and releases the map guard",
            self.inner.parametrizer_partitions.get(&key),
        ) else {
            return Err(Report::new(BranchOwnershipError::Unavailable));
        };
        Ok(service.value().clone())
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
    async fn refresh_unit_partition_view(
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
        let question = service.confirmation.begin_question();
        let table = self
            .fetch_branch_partition_view(&service.subject, owner, None)
            .await?;
        service.take_read_table(&table, question);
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
                return BranchTableView::replace_from_wire(order, owner, page_version, entries)
                    .ok_or_else(|| Report::new(BranchOwnershipError::UnexpectedAnswer));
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
            .iter()
            .filter(|service| &service.key().entity.domain == domain)
            .map(|service| service.key().clone())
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
        let page = ForgetPage::of(key, holder);
        self.request_partition_forget(&claim, &page, ForgetAwaitedBy::Transition)
            .await?;
        if let Some(owner) = service.owner.lock().await.as_mut() {
            owner.table.confirm_forgotten(key, holder);
        }
        Ok(FormerPartitionForget::Confirmed)
    }

    /// Takes the key `ordered` over from the partition that may still hold it outside its place, so
    /// that this partition goes on with the key's branch rather than starting the key afresh. The
    /// branch keeps its incarnation and its activity; the acceptance at `accepted_at` of a record
    /// that asks for the key counts as activity too.
    ///
    /// Returns the partition that gave the branch away, which the caller then has forget it. The
    /// branch stays here at least until that is done, so a record that asked for it finds it.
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
    ) -> Result<Option<Unit>, RemoteOperationFailure> {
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
        self.admit_released_branch(service, owner, ordered, &released, accepted_at)
            .await?;
        Ok(Some(released.holder))
    }

    /// Asks the partition that holds `key` outside its place to release it to the partition of
    /// `service`. Returns what it released, or nothing when no other partition holds the key.
    ///
    /// Only the partition that may hold the key can say that it does not. The schedule keeps it for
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
        let claim = service.claim_from(holder);
        let outcome = self
            .request_partition_release(&claim, key, PartitionReleaseTime::WorkFinished)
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
        ordered: &OrderedBranchKey,
        released: &ReleasedFromPartition,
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
                BranchDecisionKind::Keep | BranchDecisionKind::Drain => {}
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
        let placed_in = transition.unit.current.unit_of(&Some(key.clone())).ok();
        if transition.unit.epoch != subject.epoch || placed_in != Some(subject.claimant) {
            return Err(RemoteOperationFailure::not_ready(failure_subject));
        }
        // A cut that asked for its instant may have read the claimant's partition before the
        // claimant took the branch over, so it must still find the branch here.
        let _backup_publication = self.backup_publication_after_cuts(&subject.domain).await;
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
            follows: self.service.view.load().version,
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
    /// `version`, the way a node takes the table that it reads for a branch it lacks.
    pub(super) fn replace(
        &self,
        version: u64,
        branches: impl IntoIterator<Item = (BranchKey, u64)>,
    ) {
        let question = self.service.confirmation.begin_question();
        let owner = self.service.scheduled_owner.clone();
        self.service
            .take_read_table(&test_table_view(owner, version, branches), question);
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
            assert!(
                self.service.publish_own(owner, publication),
                "the view of a test partition misses no decision"
            );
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
pub(super) fn test_table_view(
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
        self.install_test_owned_branch_partition_of_epoch(
            domain,
            parametrizer,
            unit,
            PartitionEpochNumber::FIRST,
            owner,
        )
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
        self.install_test_partition_service(subject, None, owner)
    }

    /// Installs the service of the partition `subject`, which `owner` decides, with the `registry`
    /// it decides by when that is this node.
    fn install_test_partition_service(
        &self,
        subject: BranchPartitionSubject,
        registry: Option<ParametrizerPartition>,
        owner: ClusterNodeName,
    ) -> TestBranchPartition {
        let freeze = OwnershipHandoffFreezeState::of_unit(self, partition_key(&subject));
        let changes = self.parametrizer_branch_changes(&subject.domain, &subject.parametrizer);
        let service = ParametrizerPartitionService::new(
            subject,
            registry,
            owner,
            RelayPartitioning::Whole,
            tenant_order(),
            1,
            freeze,
            changes,
        );
        self.install_partition_service(&service);
        TestBranchPartition { service }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod owner_history_tests;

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
            Default::default(),
            Arc::default(),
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
    fn capacity_eviction_and_creation_are_one_partition_table_revision() {
        let mut owner = ParametrizerPartition::new(
            subject(),
            NonZeroUsize::new(2).expect("positive limit"),
            std::time::Duration::from_secs(60),
            Vec::new(),
            tenant_order(),
            nervix_models::CheckpointLineage::new(1).into(),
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
    }

    #[test]
    fn lowering_a_partition_share_removes_its_oldest_branches_without_another_record() {
        let mut owner = ParametrizerPartition::new(
            subject(),
            NonZeroUsize::new(3).expect("positive limit"),
            std::time::Duration::from_secs(60),
            Vec::new(),
            tenant_order(),
            nervix_models::CheckpointLineage::new(1).into(),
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
            nervix_models::CheckpointLineage::new(1).into(),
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
            nervix_models::CheckpointLineage::new(1).into(),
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
            nervix_models::CheckpointLineage::new(1).into(),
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
        let kept = follower.branches.checked();
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].0.inherited_origin(), new.inherited_origin());
    }

    #[test]
    fn a_delayed_older_report_does_not_change_lru_order() {
        let mut owner = ParametrizerPartition::new(
            subject(),
            NonZeroUsize::new(2).expect("positive limit"),
            std::time::Duration::from_secs(60),
            Vec::new(),
            tenant_order(),
            nervix_models::CheckpointLineage::new(1).into(),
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
    fn a_claimed_branch_keeps_its_incarnation_and_evicts_only_this_partitions_lru() {
        let mut owner = ParametrizerPartition::new(
            subject(),
            NonZeroUsize::new(2).expect("positive limit"),
            std::time::Duration::from_secs(60),
            Vec::new(),
            tenant_order(),
            nervix_models::CheckpointLineage::new(1).into(),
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
                        nervix_models::CheckpointLineage::new(1).into(),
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
                        Default::default(),
                        Arc::default(),
                    );
                    let writer = service.clone();
                    let b_writer = b.clone();
                    let a_report = a.clone();
                    let publishing = nervix_primitives::task::spawn(async move {
                        let mut guard = writer.owner.lock().await;
                        let owner = guard.as_mut().expect("this node owns the partition");
                        let placed = owner.place(ordered(&b_writer), at(2));
                        let publication = placed.publication.expect("capacity changes the table");
                        assert!(writer.publish_own(owner, &publication));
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
