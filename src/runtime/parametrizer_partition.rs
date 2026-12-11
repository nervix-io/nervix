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

use error_stack::{Report, ResultExt as _};
use imbl::{GenericHashMap, shared_ptr::DefaultSharedPtr};
use meticulous::OptionExt as _;
use nervix_interconnect::{
    BranchActivitySource, BranchDecisionChange, BranchDecisionKind, BranchOwnershipAnswer,
    BranchOwnershipRequest, BranchPartitionSubject, BranchPlaceMode, BranchTableEntryWire,
    BranchTablePublication, PartitionClaimOutcome, PartitionClaimStep, PartitionClaimSubject,
    ReleasedBranch, ReleasedKey, RemoteOperationFailure, RemoteOperationSubject, RuntimeStateKind,
};
use nervix_models::{
    ClusterNodeName, DomainName, DomainNodeRef, DomainNodeUnitRef, ModelKind, ModelName, NodeRef,
    ParametrizerName, PartitionEpochNumber, Timestamp, Unit, parse_duration_text,
};
use nervix_primitives::{
    publication::ArcSwap,
    sync::{Arc, Mutex, StdArc, blocking, watch},
    task::AbortOnDropHandle,
    time::Instant,
};

use super::{
    BranchKey, BranchRegistry, BranchSnapshotEntry, NodeSave, PersistedRuntimeStateEntry,
    RelayPartitioning, Runtime, partition_claims::UnitPartitionTransition,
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
    pub(super) draining: bool,
    pending_forget: Option<Unit>,
}

/// The owner's immutable publication. Only the owner constructs its next value.
#[derive(Clone, Default)]
pub(super) struct BranchTable {
    pub(super) branches: BranchMap,
    pub(super) version: u64,
}

/// The one view this cluster node keeps of a partition's published table. It has no eviction
/// method and receives only the owner's typed decisions or its complete resynchronization.
#[derive(Clone, Default)]
pub(super) struct BranchTableView {
    pub(super) branches: BranchMap,
    pub(super) version: u64,
    owner: Option<ClusterNodeName>,
}

impl BranchTableView {
    pub(super) fn entry(&self, key: &BranchKey) -> Option<BranchTableEntry> {
        self.branches.get(key).copied()
    }

    pub(super) fn apply(&self, publication: &BranchTablePublication) -> Option<Self> {
        if publication.version <= self.version {
            return Some(self.clone());
        }
        let mut next = self.clone();
        for change in &publication.changes {
            let key = BranchKey::from_remote_key(change.key.clone())
                .ok()
                .flatten()?;
            match change.kind {
                BranchDecisionKind::Create | BranchDecisionKind::Keep => {
                    if change.kind == BranchDecisionKind::Keep
                        && next.branches.remove(&key)?.incarnation != change.incarnation
                    {
                        return None;
                    }
                    next.branches.insert(
                        key,
                        BranchTableEntry {
                            incarnation: change.incarnation,
                            draining: false,
                            pending_forget: None,
                        },
                    );
                }
                BranchDecisionKind::Drain => {
                    let entry = next.branches.get_mut(&key)?;
                    if entry.incarnation != change.incarnation {
                        return None;
                    }
                    entry.draining = true;
                }
                BranchDecisionKind::Remove => {
                    if next
                        .branches
                        .get(&key)
                        .is_some_and(|entry| entry.incarnation == change.incarnation)
                    {
                        next.branches.remove(&key);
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
            next.branches.insert(
                key,
                BranchTableEntry {
                    incarnation: entry.incarnation,
                    draining: entry.draining,
                    pending_forget: None,
                },
            );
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
            table.branches.insert(
                entry.key,
                BranchTableEntry {
                    incarnation: entry.incarnation,
                    draining: false,
                    pending_forget: None,
                },
            );
        }
        Self {
            registry,
            table,
            subject,
            limit,
            ttl,
            peers,
            last_persisted_lsm: 0,
            needs_resync: false,
            transition: None,
            holdings: None,
            catalog_done: false,
        }
    }

    /// Restore one lifetime directly into the partition owner's registry and published table.
    /// The checkpoint's revision is installed after its final entry.
    fn restore_entry(&mut self, key: BranchKey, last_ingestion: Timestamp, incarnation: u64) {
        self.registry
            .insert_restored(key.clone(), last_ingestion, incarnation, ());
        self.table.branches.insert(
            key,
            BranchTableEntry {
                incarnation,
                draining: false,
                pending_forget: None,
            },
        );
    }

    /// Decide synchronously from this partition's registry, then publish removal and creation as
    /// one immutable revision. The entry point still holds the source record while the caller
    /// distributes that revision.
    pub(super) fn place(&mut self, key: BranchKey, accepted_at: Timestamp) -> PlacedBranch {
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
                // is an upper bound on active branches, including any branch already draining. In
                // either case no eviction candidate or full scan is needed.
                decide_branch_placement(present, self.registry.len(), self.limit, None)
            } else {
                let active = |candidate: &BranchKey| {
                    !self
                        .table
                        .branches
                        .get(candidate)
                        .is_some_and(|entry| entry.draining)
                        && self.transition.as_ref().is_none_or(|transition| {
                            !transition.misplaces(&Some(candidate.clone()))
                        })
                };
                decide_branch_placement(
                    present,
                    self.registry
                        .branches()
                        .filter(|(candidate, _)| active(candidate))
                        .count(),
                    self.limit,
                    self.registry
                        .branches()
                        .find(|(candidate, _)| active(candidate))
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
                self.table.branches.insert(
                    key.clone(),
                    BranchTableEntry {
                        incarnation,
                        draining: false,
                        pending_forget: None,
                    },
                );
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

    /// Install the holder's exact lifetime before acknowledging its forget. The branch limit
    /// applies to keys this partition owns now, not to old keys it temporarily holds for peers.
    fn admit_claimed(
        &mut self,
        key: BranchKey,
        last_activity: Timestamp,
        incarnation: u64,
        holder: Unit,
    ) -> BranchTablePublication {
        let active = |candidate: &BranchKey| {
            !self
                .table
                .branches
                .get(candidate)
                .is_some_and(|entry| entry.draining)
                && self
                    .transition
                    .as_ref()
                    .is_none_or(|transition| !transition.misplaces(&Some(candidate.clone())))
        };
        let active_count = self
            .registry
            .branches()
            .filter(|(candidate, _)| active(candidate))
            .count();
        let retire = (active_count >= self.limit.get())
            .then(|| {
                self.registry
                    .branches()
                    .find(|(candidate, _)| active(candidate))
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
                incarnation,
                draining: false,
                pending_forget: Some(holder),
            },
        );
        self.table.version = self.registry.version();
        if let Some(holdings) = self.holdings.as_mut() {
            holdings.claimed_one();
            holdings.publish(0, 0);
        }
        changes.push(BranchDecisionChange {
            key: BranchKey::to_remote_key(&Some(key)),
            incarnation,
            kind: BranchDecisionKind::Create,
        });
        BranchTablePublication {
            subject: self.subject.clone(),
            version: self.table.version,
            changes,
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
        if self
            .table
            .branches
            .get(key)
            .is_some_and(|entry| entry.draining)
            || self.registry.incarnation_of(key) != Some(incarnation)
        {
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
        let draining = self
            .table
            .branches
            .get(key)
            .is_some_and(|entry| entry.draining);
        if decide_branch_lifetime(true, draining, BranchLifetimeIntent::ReleaseForClaim)
            == BranchLifetimeDecision::Keep
        {
            return (outcome, None);
        }
        if let Some(table_entry) = self.table.branches.get_mut(key) {
            table_entry.draining = true;
        }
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
            self.table
                .branches
                .get(key)
                .is_some_and(|entry| entry.draining),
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

    pub(super) fn expire(&mut self, now: Timestamp) -> Option<BranchTablePublication> {
        let expired = self.registry.idle_keys(now, self.ttl, |key, _| {
            self.table
                .branches
                .get(key)
                .is_some_and(|entry| entry.draining)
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
                self.table
                    .branches
                    .get(&key)
                    .is_some_and(|entry| entry.draining),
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
            self.table.branches.remove(&key);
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

    pub(super) fn entries_wire(&self) -> Vec<BranchTableEntryWire> {
        self.table
            .branches
            .iter()
            .map(|(key, entry)| BranchTableEntryWire {
                key: BranchKey::to_remote_key(&Some(key.clone())),
                incarnation: entry.incarnation,
                draining: entry.draining,
            })
            .collect()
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
    maintenance: blocking::Mutex<Option<AbortOnDropHandle<()>>>,
}

impl ParametrizerPartitionService {
    pub(super) fn new(
        subject: BranchPartitionSubject,
        owner: Option<ParametrizerPartition>,
        scheduled_owner: ClusterNodeName,
        partitioning: RelayPartitioning,
        generation: u64,
    ) -> Arc<Self> {
        let view = match &owner {
            Some(owner) => BranchTableView {
                branches: owner.table.branches.clone(),
                version: owner.table.version,
                owner: Some(scheduled_owner.clone()),
            },
            // A follower has no authoritative table until the owner sends a full publication or
            // answers a query. An empty starting view must not authorize removing retained
            // branch state after a schedule handoff.
            None => BranchTableView::default(),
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
            maintenance: blocking::Mutex::new(None),
        })
    }

    pub(super) fn changes(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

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
        // Only a removal or drain can make a follower's retained handle stale. A create
        // already answers its waiting entry point; waking every follower to scan all its
        // handles would make admitting many distinct keys quadratic.
        if valid.get()
            && publication.changes.iter().any(|change| {
                matches!(
                    change.kind,
                    BranchDecisionKind::Remove | BranchDecisionKind::Drain
                )
            })
        {
            self.changed.send_replace(self.view.load().version);
        }
        valid.get()
    }

    fn replace_view(&self, view: BranchTableView) {
        self.view.rcu(|current| {
            if current.owner == view.owner && current.version > view.version {
                current.clone()
            } else {
                StdArc::new(view.clone())
            }
        });
        self.changed.send_replace(self.view.load().version);
    }

    /// A full table from the currently scheduled owner supersedes the old owner's revision.
    /// A promoted replica can resume from a lower durable revision than a follower last saw.
    fn replace_view_after_handoff(&self, view: BranchTableView) {
        let version = view.version;
        self.view.store(StdArc::new(view));
        self.changed.send_replace(version);
    }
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
        Ok(PersistedRuntimeStateEntry {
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
    pub(super) fn branch_partition_views_hold_incarnation(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
        incarnation: u64,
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
            if view
                .entry(key)
                .is_some_and(|entry| entry.incarnation == incarnation)
            {
                return Some(true);
            }
        }
        (!unknown).then_some(false)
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
        let service = self.branch_partition_service(&subject)?;
        let owner = self.branch_partition_owner(&subject)?;
        let view = service.view.load();
        if view.owner.as_ref() != Some(&owner) {
            return Err(Report::new(BranchOwnershipError::Unavailable));
        }
        Ok(match view.entry(key) {
            Some(entry) if !entry.draining => Some(entry.incarnation),
            _ => None,
        })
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
        nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one short lookup reads the previous installed epoch while preparation is in flight",
            self.inner
                .previous_parametrizer_partitions
                .get(&(key, subject.epoch)),
        )
        .filter(|service| service.subject == *subject)
        .map(|service| service.value().clone())
        .ok_or_else(|| Report::new(BranchOwnershipError::Unavailable))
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
        let answer = self
            .send_branch_ownership_request(
                &subject,
                BranchOwnershipRequest::Query {
                    subject: subject.clone(),
                },
            )
            .await?;
        if self.branch_partition_owner(&subject)? != owner {
            return Err(Report::new(BranchOwnershipError::Unavailable));
        }
        let BranchOwnershipAnswer::Table { version, entries } = answer else {
            return Err(Report::new(BranchOwnershipError::UnexpectedAnswer));
        };
        let view = BranchTableView::replace_from_wire(owner, version, entries)
            .ok_or_else(|| Report::new(BranchOwnershipError::UnexpectedAnswer))?;
        service.replace_view(view);
        Ok(())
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
            reason = "a committed schedule installs each partition unit once"
        )
    )]
    pub(super) async fn install_parametrizer_partitions(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        local_node_id: &ClusterNodeName,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        // Only nodes executing graph units can admit branch input. A stopped or drained
        // replica need not acknowledge a new decision; if promoted, it fetches the full
        // table before it admits input.
        let peer_set = revision
            .nodes
            .values()
            .flat_map(|node| {
                node.units
                    .keys()
                    .filter_map(|unit| node.unit_execution_node(*unit).cloned())
            })
            .collect::<BTreeSet<_>>();
        let peers = peer_set
            .into_iter()
            .filter(|peer| peer != local_node_id)
            .collect::<Vec<_>>();
        let mut expected = Vec::new();
        for node in revision.nodes.values() {
            let Some(declaration) = &node.parametrizer else {
                continue;
            };
            let ttl = parse_duration_text(&declaration.ttl)
                .change_context(BranchOwnershipError::InvalidTtl)?;
            let count = usize::try_from(declaration.max_branches.get())
                .map_err(|_| Report::new(BranchOwnershipError::InvalidLimit))?;
            let limit = NonZeroUsize::new(count)
                .ok_or_else(|| Report::new(BranchOwnershipError::InvalidLimit))?;
            let epoch = match revision.partition_epochs.get(&declaration.name) {
                Some(epoch) => epoch.number,
                None => PartitionEpochNumber::FIRST,
            };
            let partitioning = match revision.partition_epochs.get(&declaration.name) {
                Some(epoch) => RelayPartitioning::of_partitions(epoch.partitions),
                None => RelayPartitioning::of(node.resolved_parametrization.as_ref()),
            };
            for unit in node.units.keys().copied() {
                let scheduled_owner = node
                    .unit_execution_node(unit)
                    .cloned()
                    .ok_or_else(|| Report::new(BranchOwnershipError::Unavailable))?;
                let subject = BranchPartitionSubject {
                    domain: domain.clone(),
                    parametrizer: declaration.name.clone(),
                    unit,
                    epoch,
                };
                let service_key = partition_key(&subject);
                expected.push(service_key.clone());
                let existing = self
                    .inner
                    .parametrizer_partitions
                    .get(&service_key)
                    .map(|service| service.value().clone());
                let mut retained = None;
                if let Some(existing) = &existing {
                    let mut current = existing.owner.lock().await;
                    if let Some(current) = current.as_mut()
                        && current.subject == subject
                        && existing.scheduled_owner == scheduled_owner
                        && node.unit_executes_on(unit, local_node_id)
                    {
                        current.limit = limit;
                        current.ttl = ttl;
                        current.peers = peers.clone();
                        current.needs_resync = true;
                        continue;
                    }
                    if current.is_none()
                        && existing.subject == subject
                        && existing.scheduled_owner == scheduled_owner
                        && !node.unit_executes_on(unit, local_node_id)
                    {
                        continue;
                    }
                    if existing.subject != subject {
                        if let Some(current) = current.as_ref()
                            && existing.scheduled_owner == scheduled_owner
                        {
                            // A new epoch can be prepared before the old owner's next
                            // checkpoint. Carry its current lifetime and origin metadata into
                            // the new owner on this node, including the LRU order.
                            retained = Some((
                                current.registry.snapshot_entries(),
                                current.registry.version(),
                            ));
                        }
                        // Another node may still run the previous schedule while this one
                        // prepares the next. Its old entry points need this exact epoch's
                        // owner and table until cluster activation.
                        drop(current);
                        self.inner.previous_parametrizer_partitions.insert(
                            (service_key.clone(), existing.subject.epoch),
                            existing.clone(),
                        );
                    } else {
                        if let Some(current) = current.as_ref() {
                            for entry in current.registry.snapshot_entries() {
                                self.observe_owned_branch_removed(
                                    domain,
                                    &current.subject.parametrizer,
                                    &entry.key,
                                    None,
                                );
                            }
                        }
                        drop(current);
                        let maintenance = existing.maintenance.lock().take();
                        if let Some(maintenance) = maintenance {
                            maintenance.abort();
                            if let Err(error) = maintenance.await {
                                tracing::debug!(?error, "replaced branch maintenance task ended");
                            }
                        }
                    }
                }
                let owner = if node.unit_executes_on(unit, local_node_id) {
                    let placement = self
                        .state_placement_for_unit(
                            domain,
                            RuntimeStateKind::BranchLru,
                            ModelKind::Parametrizer,
                            &node.identifier,
                            unit,
                            None,
                        )
                        .change_context(BranchOwnershipError::StatePlacement)?;
                    let mut owner = ParametrizerPartition::new(
                        subject.clone(),
                        limit,
                        ttl,
                        peers.clone(),
                        BranchRegistry::new(),
                    );
                    let restored = self
                        .restorable_branch_lru_snapshot(&placement)
                        .change_context(BranchOwnershipError::Restore)?;
                    if let Some((entries, version)) = retained {
                        for BranchSnapshotEntry {
                            key,
                            last_ingestion,
                            incarnation,
                        } in entries
                        {
                            owner.restore_entry(key, last_ingestion, incarnation);
                        }
                        owner.registry.set_version(version);
                        owner.table.version = version;
                        if let Some(restored) = restored {
                            self.release_restored_branch_lru_snapshot(restored);
                        }
                    } else if let Some(restored) = restored {
                        let lsm = restored.lsm();
                        for BranchSnapshotEntry {
                            key,
                            last_ingestion,
                            incarnation,
                        } in restored
                            .branches()
                            .change_context(BranchOwnershipError::Restore)?
                        {
                            let key =
                                key.ok_or_else(|| Report::new(BranchOwnershipError::Restore))?;
                            owner.restore_entry(key, last_ingestion, incarnation);
                        }
                        owner.registry.set_version(lsm);
                        owner.table.version = lsm;
                        owner.last_persisted_lsm = lsm;
                        self.release_restored_branch_lru_snapshot(restored);
                    }
                    owner.needs_resync = true;
                    owner.transition = UnitPartitionTransition::of(node, unit);
                    if let Some(transition) = owner.transition.as_ref() {
                        owner.holdings = Some(HoldingsTracker::begin(
                            self,
                            partition_key(&subject),
                            transition,
                            owner.registry.branches().map(|(key, _)| Some(key.clone())),
                        ));
                    }
                    self.register_branch_lifecycle_metrics(domain, Some(&declaration.name));
                    for entry in owner.registry.snapshot_entries() {
                        self.observe_owned_branch_created(domain, &declaration.name, &entry.key);
                    }
                    Some(owner)
                } else {
                    None
                };
                let service = ParametrizerPartitionService::new(
                    subject.clone(),
                    owner,
                    scheduled_owner,
                    partitioning,
                    self.next_branch_place_request(),
                );
                self.inner
                    .parametrizer_partitions
                    .insert(service_key, service.clone());
                if node.unit_executes_on(unit, local_node_id) {
                    self.start_parametrizer_partition_maintenance(&service);
                }
            }
        }
        let stale = self
            .inner
            .parametrizer_partitions
            .iter()
            .filter(|service| {
                &service.key().entity.domain == domain && !expected.contains(service.key())
            })
            .map(|service| service.key().clone())
            .collect::<Vec<_>>();
        for key in stale {
            if let Some((_, service)) = self.inner.parametrizer_partitions.remove(&key) {
                self.inner
                    .previous_parametrizer_partitions
                    .insert((key, service.subject.epoch), service);
            }
        }
        Ok(())
    }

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
            reason = "installation starts one maintenance task for the owner"
        )
    )]
    fn start_parametrizer_partition_maintenance(
        &self,
        service: &Arc<ParametrizerPartitionService>,
    ) {
        let runtime = self.clone();
        let domain = service.subject.domain.clone();
        let subject = service.subject.clone();
        let generation = service.generation;
        let scan_interval = self.inner.branch_expiration_scan_interval;
        let snapshot_interval = self.state_snapshot_interval();
        let maintenance_interval = scan_interval.min(snapshot_interval);
        let clock = match self.bind_domain_clock(&domain) {
            Ok(clock) => clock,
            Err(error) => {
                self.events().report_error(format!(
                    "failed to bind parametrizer partition clock in domain '{}': {error:#}",
                    domain.as_str(),
                ));
                return;
            }
        };
        #[cfg_attr(
            nervix_lint,
            nervix::context(
                recurring,
                reason = "one partition maintenance tick at the shorter declared expiry scan or \
                          snapshot cadence"
            )
        )]
        let task = nervix_primitives::task::spawn(async move {
            let mut node_save = runtime.inner.node_save.subscribe();
            let mut next_expiration_scan = Instant::now() + scan_interval;
            let mut next_snapshot = Instant::now() + snapshot_interval;
            loop {
                if *node_save.borrow() == NodeSave::Saving {
                    break;
                }
                nervix_primitives::select! {
                    () = nervix_primitives::time::sleep(maintenance_interval) => {},
                    _ = node_save.changed() => {},
                }
                if *node_save.borrow() == NodeSave::Saving {
                    break;
                }
                let Some(service) = nervix_primitives::expect_lint!(
                    nervix::sync_acquisition,
                    "one maintenance lookup per declared scan or snapshot tick observes whether \
                     this generation is still installed",
                    runtime.branch_partition_service(&subject).ok(),
                ) else {
                    break;
                };
                if service.generation != generation {
                    break;
                }
                let scan_due = Instant::now() >= next_expiration_scan;
                let snapshot = if scan_due {
                    match clock.snapshot() {
                        Ok(snapshot) => Some(snapshot),
                        Err(_) => break,
                    }
                } else {
                    None
                };
                let mut guard = nervix_primitives::expect_lint!(
                    nervix::sync_acquisition,
                    "one partition owner lock per declared scan or snapshot tick serializes \
                     expiry and checkpoints with placement and reports",
                    service.owner.lock().await,
                );
                let Some(owner) = guard.as_mut() else {
                    break;
                };
                let _backup_publication = runtime.backup_publication(&owner.subject.domain);
                if let Some(publication) =
                    snapshot.and_then(|snapshot| owner.expire(snapshot.now()))
                {
                    if let Err(error) = runtime.persist_partition_registry(owner) {
                        runtime.events().report_error(format!(
                            "failed to persist parametrizer partition expiry: {error:#}"
                        ));
                        continue;
                    }
                    for change in &publication.changes {
                        if let Some(key) = BranchKey::from_remote_key(change.key.clone())
                            .ok()
                            .flatten()
                        {
                            runtime.observe_owned_branch_removed(
                                &owner.subject.domain,
                                &owner.subject.parametrizer,
                                &key,
                                Some(BranchEvictionReason::Ttl),
                            );
                        }
                    }
                    service.publish(&publication);
                    if let Err(error) = nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "each expiry revision is sent once to this partition's scheduled \
                         followers after its registry change",
                        runtime.send_partition_publication(owner, publication),
                    )
                    .await
                    {
                        owner.needs_resync = true;
                        runtime.events().report_error(format!(
                            "failed to publish parametrizer partition expiry: {error}"
                        ));
                    }
                }
                if scan_due {
                    next_expiration_scan = Instant::now() + scan_interval;
                }
                if owner.needs_resync {
                    match nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "a missed expiry publication makes this owner retry one full follower \
                         snapshot on the next maintenance tick",
                        runtime.send_partition_table_snapshot(owner),
                    )
                    .await
                    {
                        Ok(()) => owner.needs_resync = false,
                        Err(error) => runtime.events().report_error(format!(
                            "failed to resynchronize parametrizer partition followers: {error}"
                        )),
                    }
                }
                if let Err(error) = runtime.persist_partition_registry(owner) {
                    runtime.events().report_error(format!(
                        "failed to persist parametrizer partition before handoff: {error:#}"
                    ));
                    continue;
                }
                if owner.needs_resync {
                    // The old holder keeps a moved key until the new owner's complete
                    // table is visible to every running follower.
                    continue;
                }
                // The table is persistent: clone one immutable view for this pass while the
                // owner clears successful forgets in its current table.
                for (key, entry) in owner.table.clone().branches.iter() {
                    let Some(holder) = entry.pending_forget else {
                        continue;
                    };
                    if nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "a moved key is forgotten only after its claimant has the branch \
                         lifetime; a failed attempt retries on the next maintenance tick",
                        runtime.forget_claimed_partition_key(owner, key, holder),
                    )
                    .await
                    .is_ok()
                        && let Some(entry) = owner.table.branches.get_mut(key)
                    {
                        entry.pending_forget = None;
                    }
                }
                if !owner.catalog_done {
                    if let Some(transition) = owner.transition.clone() {
                        if transition.is_current_unit() && !transition.needs_key_lookup() {
                            let entity = NodeRef::new(
                                ModelKind::Parametrizer,
                                ModelName::from(&owner.subject.parametrizer),
                            );
                            match nervix_primitives::expect_lint!(
                                nervix::lifecycle_call,
                                "one repartition catalog read is retried after failure until this \
                                 owner reconciles all inherited keys",
                                runtime.read_partition_catalog(
                                    &owner.subject.domain,
                                    &entity,
                                    &transition,
                                ),
                            )
                            .await
                            {
                                Ok(catalog) => {
                                    let mut complete = true;
                                    for cataloged in catalog.into_keys() {
                                        if owner.registry.contains_key(&cataloged.key) {
                                            if nervix_primitives::expect_lint!(
                                                nervix::lifecycle_call,
                                                "one already held catalog key is forgotten from \
                                                 its previous partition after this owner has it",
                                                runtime.forget_claimed_partition_key(
                                                    owner,
                                                    &cataloged.key,
                                                    cataloged.holder,
                                                ),
                                            )
                                            .await
                                            .is_err()
                                            {
                                                complete = false;
                                            }
                                        } else if nervix_primitives::expect_lint!(
                                            nervix::lifecycle_call,
                                            "one catalog key is claimed from its previous \
                                             partition during this repartition epoch",
                                            runtime.claim_partition_key(
                                                &service,
                                                owner,
                                                &cataloged.key,
                                            ),
                                        )
                                        .await
                                        .is_err()
                                        {
                                            complete = false;
                                        }
                                    }
                                    owner.catalog_done = complete;
                                }
                                Err(error) => runtime.events().report_error(format!(
                                    "failed to read parametrizer partition claim catalog: \
                                     {error:#}"
                                )),
                            }
                        } else {
                            owner.catalog_done = true;
                        }
                    } else {
                        owner.catalog_done = true;
                    }
                }
                if Instant::now() >= next_snapshot {
                    if let Err(error) = runtime.persist_partition_registry(owner) {
                        runtime.events().report_error(format!(
                            "failed to persist parametrizer partition activity: {error:#}"
                        ));
                    }
                    next_snapshot = Instant::now() + snapshot_interval;
                }
            }
        });
        *service.maintenance.lock() = Some(AbortOnDropHandle::new(task));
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
                BranchDecisionKind::Keep | BranchDecisionKind::Drain => {}
            }
        }
        service.publish(&publication);
        if owner.needs_resync {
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

    /// Answer an authenticated request. A remote follower installs exactly the owner's published
    /// transition, while only the scheduled owner may change a registry.
    pub(crate) async fn answer_branch_ownership(
        &self,
        peer: &ClusterNodeName,
        request: BranchOwnershipRequest,
    ) -> Result<BranchOwnershipAnswer, RemoteOperationFailure> {
        match request {
            BranchOwnershipRequest::Place {
                subject,
                key,
                source,
                mode: _,
                accepted_at,
                ..
            } => {
                if &source != peer {
                    return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                }
                let service = self
                    .branch_partition_service(&subject)
                    .map_err(|_| RemoteOperationFailure::unavailable(subject_failure(&subject)))?;
                let key = BranchKey::from_remote_key(key)
                    .ok()
                    .flatten()
                    .ok_or_else(|| RemoteOperationFailure::rejected(subject_failure(&subject)))?;
                let mut owner = nervix_primitives::expect_lint!(
                    nervix::sync_acquisition,
                    "one partition owner lock serializes a new-key place request with expiry and \
                     reports",
                    service.owner.lock().await,
                );
                if !self.serves_branch_partition(&subject) {
                    return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                }
                let owner = owner
                    .as_mut()
                    .ok_or_else(|| RemoteOperationFailure::rejected(subject_failure(&subject)))?;
                if owner.subject != subject {
                    return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                }
                // This node may have prepared a newer epoch than the source still runs.
                // Validate against the requested service's layout, not the node's newest
                // execution, while the old service remains available.
                let belongs = service
                    .partitioning
                    .unit_of(&Some(key.clone()))
                    .is_ok_and(|unit| unit == subject.unit);
                if !belongs {
                    return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                }
                if owner
                    .table
                    .branches
                    .get(&key)
                    .is_some_and(|entry| entry.draining)
                {
                    return Err(RemoteOperationFailure::not_ready(subject_failure(&subject)));
                }
                let _backup_publication = self.backup_publication(&subject.domain);
                if !owner.registry.contains_key(&key) {
                    nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "a new key makes at most one claim from its previous partition during the \
                         current repartition epoch",
                        self.claim_partition_key(&service, owner, &key),
                    )
                    .await?;
                }
                let placed = owner.place(key, accepted_at);
                if let Some(publication) = &placed.publication {
                    // The route waits for the owner decision and its publication. The registry's
                    // complete lifecycle is checkpointed at the declared snapshot cadence and
                    // again before backup, handoff and stop. Encoding it for every new key would
                    // make a large below-limit intake quadratic in both bytes and work.
                    for change in &publication.changes {
                        let Some(key) = BranchKey::from_remote_key(change.key.clone())
                            .ok()
                            .flatten()
                        else {
                            continue;
                        };
                        match change.kind {
                            BranchDecisionKind::Create => self.observe_owned_branch_created(
                                &subject.domain,
                                &subject.parametrizer,
                                &key,
                            ),
                            BranchDecisionKind::Remove => self.observe_owned_branch_removed(
                                &subject.domain,
                                &subject.parametrizer,
                                &key,
                                Some(BranchEvictionReason::Lru),
                            ),
                            BranchDecisionKind::Keep | BranchDecisionKind::Drain => {}
                        }
                    }
                    service.publish(publication);
                }
                if owner.needs_resync {
                    nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "one missed publication makes this owner resynchronize its scheduled \
                         followers before it answers another place",
                        self.send_partition_table_snapshot(owner),
                    )
                    .await?;
                    owner.needs_resync = false;
                } else if let Some(publication) = &placed.publication
                    && let Err(error) = nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "each branch-table revision is sent once to this partition's scheduled \
                         followers after its placement decision",
                        self.send_partition_publication(owner, publication.clone()),
                    )
                    .await
                {
                    owner.needs_resync = true;
                    return Err(error);
                }
                Ok(BranchOwnershipAnswer::Placed {
                    incarnation: placed.incarnation,
                    version: owner.table.version,
                })
            }
            BranchOwnershipRequest::Withdraw {
                subject, source, ..
            } => {
                if &source != peer {
                    return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                }
                if !self.serves_branch_partition(&subject) {
                    return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                }
                // Place is answered immediately in this revision, so there is no owner-side
                // reservation to remove. The entry point cancels its held record itself.
                Ok(BranchOwnershipAnswer::Withdrawn)
            }
            BranchOwnershipRequest::Report {
                subject,
                key,
                incarnation,
                source,
                accepted_at,
            } => {
                let service = self
                    .branch_partition_service(&subject)
                    .map_err(|_| RemoteOperationFailure::unavailable(subject_failure(&subject)))?;
                let key = BranchKey::from_remote_key(key)
                    .ok()
                    .flatten()
                    .ok_or_else(|| RemoteOperationFailure::rejected(subject_failure(&subject)))?;
                let mut owner = nervix_primitives::expect_lint!(
                    nervix::sync_acquisition,
                    "one partition owner lock records the follower's accepted input against the \
                     current incarnation",
                    service.owner.lock().await,
                );
                if !self.serves_branch_partition(&subject) {
                    return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                }
                let owner = owner
                    .as_mut()
                    .ok_or_else(|| RemoteOperationFailure::rejected(subject_failure(&subject)))?;
                if owner.subject != subject {
                    return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                }
                let _backup_publication = self.backup_publication(&subject.domain);
                if source != BranchActivitySource::GeneratorOutput {
                    let (reported, publication) = owner.report(&key, incarnation, accepted_at);
                    if !reported {
                        return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                    }
                    if let Some(publication) = &publication {
                        service.publish(publication);
                    }
                    if owner.needs_resync {
                        nervix_primitives::expect_lint!(
                            nervix::lifecycle_call,
                            "a missed branch-table revision makes the owner resynchronize its \
                             followers before it answers another activity report",
                            self.send_partition_table_snapshot(owner),
                        )
                        .await?;
                        owner.needs_resync = false;
                    } else if let Some(publication) = publication
                        && let Err(error) = nervix_primitives::expect_lint!(
                            nervix::lifecycle_call,
                            "the inherited key's new origin is sent to the partition followers",
                            self.send_partition_publication(owner, publication),
                        )
                        .await
                    {
                        owner.needs_resync = true;
                        return Err(error);
                    }
                }
                Ok(BranchOwnershipAnswer::Reported)
            }
            BranchOwnershipRequest::Progress {
                subject,
                key,
                incarnation: _,
                part: _,
                pending_work: _,
            } => {
                let service = self
                    .branch_partition_service(&subject)
                    .map_err(|_| RemoteOperationFailure::unavailable(subject_failure(&subject)))?;
                if !self.serves_branch_partition(&subject)
                    || nervix_primitives::expect_lint!(
                        nervix::sync_acquisition,
                        "one short owner lock checks whether a progress report targets an \
                         installed partition",
                        service.owner.lock().await,
                    )
                    .is_none()
                    || BranchKey::from_remote_key(key).ok().flatten().is_none()
                {
                    return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                }
                Ok(BranchOwnershipAnswer::Reported)
            }
            BranchOwnershipRequest::Publish(publication) => {
                let subject = &publication.subject;
                if self.branch_partition_owner(subject).as_ref().ok() != Some(peer) {
                    return Err(RemoteOperationFailure::rejected(subject_failure(subject)));
                }
                let service = self
                    .branch_partition_service(subject)
                    .map_err(|_| RemoteOperationFailure::unavailable(subject_failure(subject)))?;
                if service.view.load().owner.as_ref() != Some(peer) {
                    // Incremental changes cannot repair a table from a previous owner. The
                    // current owner will retry with a complete table instead.
                    return Err(RemoteOperationFailure::not_ready(subject_failure(subject)));
                }
                if !service.publish(&publication) {
                    return Err(RemoteOperationFailure::rejected(subject_failure(subject)));
                }
                Ok(BranchOwnershipAnswer::Published {
                    version: publication.version,
                })
            }
            BranchOwnershipRequest::ReplaceTable {
                subject,
                version,
                entries,
            } => {
                if self.branch_partition_owner(&subject).as_ref().ok() != Some(peer) {
                    return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                }
                let service = self
                    .branch_partition_service(&subject)
                    .map_err(|_| RemoteOperationFailure::unavailable(subject_failure(&subject)))?;
                if service.subject != subject {
                    return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                }
                let view = BranchTableView::replace_from_wire(peer.clone(), version, entries)
                    .ok_or_else(|| RemoteOperationFailure::rejected(subject_failure(&subject)))?;
                service.replace_view_after_handoff(view);
                Ok(BranchOwnershipAnswer::Published { version })
            }
            BranchOwnershipRequest::Query { subject } => {
                let service = self
                    .branch_partition_service(&subject)
                    .map_err(|_| RemoteOperationFailure::unavailable(subject_failure(&subject)))?;
                let owner = nervix_primitives::expect_lint!(
                    nervix::sync_acquisition,
                    "one short owner lock reads the complete table for a follower \
                     resynchronization request",
                    service.owner.lock().await,
                );
                if !self.serves_branch_partition(&subject) {
                    return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                }
                let owner = owner
                    .as_ref()
                    .ok_or_else(|| RemoteOperationFailure::rejected(subject_failure(&subject)))?;
                if owner.subject != subject {
                    return Err(RemoteOperationFailure::rejected(subject_failure(&subject)));
                }
                Ok(BranchOwnershipAnswer::Table {
                    version: owner.table.version,
                    entries: owner.entries_wire(),
                })
            }
        }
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
            service.publish(&publication);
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
        self.persist_branch_lru_snapshot(placement, PersistedRuntimeStateEntry { lsm, payload })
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
        let entries = owner.entries_wire();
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
                        entries: entries.clone(),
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
            1,
        );
        assert!(
            follower.view.load().owner.is_none(),
            "an empty follower view cannot claim to be the owner's table"
        );
        let entry = |key: BranchKey, incarnation| BranchTableEntryWire {
            key: BranchKey::to_remote_key(&Some(key)),
            incarnation,
            draining: false,
        };
        let old =
            BranchTableView::replace_from_wire(lost_owner, 100, vec![entry(tenant("old"), 100)])
                .expect("valid old owner's table");
        follower.replace_view(old);

        let recovered = BranchTableView::replace_from_wire(
            promoted_owner.clone(),
            80,
            vec![entry(tenant("recovered"), 80)],
        )
        .expect("valid promoted owner's table");
        // A follower may query the promoted owner before its first full publication arrives.
        follower.replace_view(recovered);
        assert_eq!(follower.view.load().owner.as_ref(), Some(&promoted_owner));
        assert!(follower.view.load().entry(&tenant("old")).is_none());
        assert!(follower.view.load().entry(&tenant("recovered")).is_some());

        // A delayed query from that same owner must not roll back its newer publication.
        let delayed = BranchTableView::replace_from_wire(
            promoted_owner,
            79,
            vec![entry(tenant("obsolete"), 79)],
        )
        .expect("valid delayed table");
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
            BranchRegistry::new(),
        );
        let a = tenant("A");
        let b = tenant("B");
        let c = tenant("C");
        let created_a = owner.place(a.clone(), at(1));
        let created_b = owner.place(b.clone(), at(2));
        owner.place(a.clone(), at(3));
        let created_c = owner.place(c.clone(), at(4));
        assert_eq!(owner.registry.len(), 2);
        assert!(owner.registry.contains_key(&a));
        assert!(!owner.registry.contains_key(&b));
        assert!(owner.registry.contains_key(&c));
        let publication = created_c.publication.expect("new key publishes a decision");
        assert_eq!(publication.changes.len(), 2);
        assert_eq!(publication.changes[0].kind, BranchDecisionKind::Remove);
        assert_eq!(publication.changes[1].kind, BranchDecisionKind::Create);

        let first = BranchTableView::default()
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
    fn equal_timestamp_activity_still_moves_a_branch_to_the_back_of_lru() {
        let mut owner = ParametrizerPartition::new(
            subject(),
            NonZeroUsize::new(2).expect("positive limit"),
            std::time::Duration::from_secs(60),
            Vec::new(),
            BranchRegistry::new(),
        );
        let a = tenant("A");
        let b = tenant("B");
        owner.place(a.clone(), at(1));
        let b_incarnation = owner.place(b.clone(), at(1)).incarnation;
        owner.place(a.clone(), at(1));
        owner.place(tenant("C"), at(1));
        assert!(owner.registry.contains_key(&a));
        assert!(!owner.registry.contains_key(&b));

        owner.place(b.clone(), at(2));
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
            BranchRegistry::new(),
        );
        let old = key(7, 1);
        let new = key(13, 2);
        let created = owner.place(old, at(1));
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
        let follower = BranchTableView::default()
            .apply(&created.publication.expect("creation was published"))
            .expect("create")
            .apply(&publication)
            .expect("keep");
        assert_eq!(follower.branches.len(), 1);
        assert_eq!(
            follower
                .branches
                .iter()
                .next()
                .and_then(|(key, _)| key.inherited_origin()),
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
            BranchRegistry::new(),
        );
        let a = tenant("A");
        let b = tenant("B");
        let a_incarnation = owner.place(a.clone(), at(1)).incarnation;
        owner.place(b.clone(), at(2));
        assert!(owner.report(&a, a_incarnation, at(0)).0);
        owner.place(tenant("C"), at(3));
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
            BranchRegistry::new(),
        );
        let a = tenant("A");
        let created = owner.place(a.clone(), at(1));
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
        let after = BranchTableView::default()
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
            BranchRegistry::new(),
        );
        let a = tenant("A");
        let b = tenant("B");
        let c = tenant("C");
        owner.place(a.clone(), at(1));
        owner.place(b.clone(), at(2));
        let publication = owner.admit_claimed(c.clone(), at(3), 100, Unit::SINGLE);
        assert_eq!(publication.changes[0].kind, BranchDecisionKind::Remove);
        assert_eq!(publication.changes[1].kind, BranchDecisionKind::Create);
        assert!(!owner.registry.contains_key(&a));
        assert!(owner.registry.contains_key(&b));
        assert_eq!(owner.registry.incarnation_of(&c), Some(100));
        assert_eq!(
            owner
                .table
                .branches
                .get(&c)
                .and_then(|entry| entry.pending_forget),
            Some(Unit::SINGLE)
        );
    }
}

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
                    );
                    let first = owner.place(a.clone(), at(1));
                    let old = first.incarnation;
                    let service = ParametrizerPartitionService::new(
                        subject(),
                        Some(owner),
                        ClusterNodeName::parse("node-1").expect("valid owner"),
                        RelayPartitioning::Whole,
                        1,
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
