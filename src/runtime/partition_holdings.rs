//! The keys each unit of a branch-keyed entity holds outside their partition while its
//! parametrizer's partition count changes, as the unit's owner publishes them for claimants and
//! observers.
//!
//! Layer: data plane.
//!
//! - **Owns.** Each local unit's published holdings in its parametrizer's current epoch (every key
//!   it holds that the current count places in another unit, with that unit, and each one it gave
//!   away until its node and assigned replicas have stored that; the keys it claimed; the claims
//!   it has in flight), the
//!   registry claimants and observers read them through, the announcement of every change to it,
//!   the catalog pages and holdings answers built from them, from when on the catalog of a
//!   parametrizer's partition is whole, the wait of a leader's question until the units it names
//!   settle, the way a claimant's release or forget takes to the unit that holds the key and back,
//!   the turn such steps and the demands of holders take for a place among a processor unit's
//!   commands, whether a holder keeps what a claimant asks for because its own partition goes on
//!   with it, and whether it takes a forget while a planned move may have captured its state.
//! - **Depends on.** Branch-key fingerprints, units, epochs, also the one the installed plan routes
//!   by, the interconnect answer shapes, the commands of the holding units, their counted work and
//!   their ownership freeze, and the wait for a stored revision of their state.
//! - **Must not know.** How a unit parks input, moves or stores state, or when a transition retires.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a unit publishes its holdings when it starts and whenever a key it holds \
                  outside its partition is released, forgotten, expires or is claimed, and when a \
                  key's input begins to wait for its claim or waits no more; no record path \
                  reaches this registry"
    )
)]

use imbl::{GenericOrdMap, shared_ptr::DefaultSharedPtr};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::{
    AwaitedUnitHoldings, ChangedUnitHoldings, PartitionCatalogEntry, PartitionCatalogKey,
    PartitionCatalogShard, PartitionCatalogStatus, PartitionClaimSubject,
    PartitionForgetConfirmation, PartitionHoldingsAwaitedRequest, PartitionHoldingsAwaitedResponse,
    PartitionReleaseTime, PartitionTransitionAnswer, PartitionTransitionDrainStatus,
    PartitionTransitionRequest, RemoteOperationFailure, RemoteOperationSubject,
    UnitHoldingsRevision, UnitPartitionHoldings,
};
use nervix_models::{
    BranchKeyFingerprint, DomainName, DomainNodeUnitRef, HolderStart, InheritedCopyStanding,
    ModelKind, NodeUnitRef, ParametrizerName, PartitionEpochNumber, RelayName, RemoteBranchKey,
    Unit, UnitPartitionCounts,
};
use nervix_primitives::{
    collections::DashMap,
    publication::ArcSwap,
    sync::{
        Arc, CancellationToken, Mutex, StdArc,
        atomic::{AtomicU64, Ordering},
        mpsc, oneshot, watch,
    },
};
use nervix_recovery::NoReceiver as _;
use tracing::debug;

use super::{
    BranchKey, NodeQuiesceCounters, NodeQuiesceWorkGuard, OwnershipHandoffFreezeWatch,
    ProcessorNodeCommand, RelayUnitRef, Runtime, RuntimeStateKind, RuntimeStatePlacement,
    ScheduledNodeTask, WeakRuntime,
    materialized_partition_moves::{RelayStateCommand, RowHolderRequest, RowHolderStep},
    parametrizer_partition::{
        PartitionClaimStep,
        copy_home::{HeldCopy, HeldCopyDisposition},
    },
    partition_claims::{GivenKey, KeyPartitionTarget, UnitPartitionTransition},
    processor_partition_moves::{HolderKeyRequest, HolderStep},
    remote_unit_watch::{RemoteUnitQuestion, RemoteUnitWatches},
    state_replication::{HeldBy, TakenOver, WhileMissing},
};

#[cfg(all(test, feature = "shuttle"))]
#[path = "partition_holdings_shuttle_tests.rs"]
mod shuttle_tests;

/// One claimant partition's release or forget request against a key copy held by another unit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct HeldKeyClaim<'a> {
    pub(super) claimant: Unit,
    pub(super) key: &'a BranchKey,
    pub(super) copy: HeldCopy,
    pub(super) step: PartitionClaimStep,
}

/// The keys one unit holds outside their partition, in fingerprint order. Persistent, so a
/// publication shares it rather than copying it.
pub(super) type MisplacedKeys = GenericOrdMap<BranchKeyFingerprint, MisplacedKey, DefaultSharedPtr>;

/// Where a copy can still be restored while the holder forgets its key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HoldingStatus {
    Present,
    AwaitLocalSave { revision: u64, offer: ForgetOffer },
    AwaitReplica { revision: u64, offer: ForgetOffer },
}

/// Whether offering a removal can discard a claimant's only recoverable copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ForgetOffer {
    AwaitClaimant,
    Ready,
}

/// One key a unit holds outside its partition, or whose removal its replicas have yet to store.
#[derive(Debug, Clone)]
pub(super) struct MisplacedKey {
    /// The key as the unit has it, with the origin of the last record the unit had of it.
    pub(super) key: BranchKey,
    /// The branch's incarnation when this unit is a processor holding a branch copy.
    pub(super) incarnation: Option<u64>,
    /// How this unit came to hold the copy in its origin's partition epoch.
    pub(super) standing: InheritedCopyStanding,
    pub(super) target: KeyPartitionTarget,
    pub(super) status: HoldingStatus,
}

impl MisplacedKey {
    fn is_claimable(&self) -> bool {
        matches!(
            self.status,
            HoldingStatus::Present | HoldingStatus::AwaitLocalSave { .. }
        )
    }

    /// The key as the claimant's catalog names it. A key that was given for a record names where
    /// that record came from, which can be newer than what this unit had.
    fn for_claimant(&self) -> RemoteBranchKey {
        let origin = match self.target {
            KeyPartitionTarget::Given(given) => given.asked_for,
            KeyPartitionTarget::Known(_) | KeyPartitionTarget::Unknown => {
                self.key.inherited_origin()
            }
        };
        self.key.to_remote_key_of(origin)
    }
}

/// What one unit of a branch-keyed entity holds in its parametrizer's current epoch.
#[derive(Debug, Clone)]
pub(super) struct UnitHoldings {
    pub(super) parametrizer: ParametrizerName,
    pub(super) epoch: PartitionEpochNumber,
    /// Which start of the unit's part in the transition publishes these holdings.
    pub(super) start: HolderStart,
    /// Every key the unit holds outside its partition and every removed key an assigned replica
    /// may still restore. A removed key counts toward retirement but answers no claim lookup.
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    pub(super) misplaced: MisplacedKeys,
    /// The keys the unit claimed from another unit in this epoch.
    pub(super) claimed: u64,
    /// The keys whose claim the unit has in flight: each still has its state in another unit.
    pub(super) claiming: u64,
    /// The keys whose input waits while the unit finds or claims them.
    pub(super) waiting: u64,
    /// What the registry stamped this publication with: every registration and publication of a
    /// unit's holdings on this node takes a newer revision, so a claimant waiting for a holder's
    /// part of the transition can name what it last learned.
    pub(super) revision: u64,
}

impl UnitHoldings {
    /// Notes that the unit gave up `key`, which its state lacks since `revision`. The key stays
    /// discoverable until that is stored, and counts until the assigned replicas confirm it.
    fn give_up(&mut self, key: &BranchKeyFingerprint, revision: u64) {
        let entry = self
            .misplaced
            .get_mut(key)
            .assured("a key remains published until its holder forgets it");
        entry.status = HoldingStatus::AwaitLocalSave {
            revision,
            offer: ForgetOffer::AwaitClaimant,
        };
    }

    /// The keys the unit holds outside their partition whose fingerprints follow `after`, in
    /// fingerprint order.
    pub(super) fn misplaced_after(
        &self,
        after: Option<BranchKeyFingerprint>,
    ) -> impl Iterator<Item = (&BranchKeyFingerprint, &MisplacedKey)> {
        self.all_misplaced_after(after)
            .filter(|(_, entry)| entry.is_claimable())
    }

    /// Includes locally removed keys until their replicas have stored the removal, for a claimant
    /// that may need to resume the confirmation after its own owner changes.
    fn all_misplaced_after(
        &self,
        after: Option<BranchKeyFingerprint>,
    ) -> impl Iterator<Item = (&BranchKeyFingerprint, &MisplacedKey)> {
        let lower = match after {
            Some(after) => std::ops::Bound::Excluded(after),
            None => std::ops::Bound::Unbounded,
        };
        self.misplaced.range::<_, BranchKeyFingerprint>((
            lower,
            std::ops::Bound::<BranchKeyFingerprint>::Unbounded,
        ))
    }

    /// The keys this unit's part of the transition still has to move: those it holds outside
    /// their partition and those it is claiming.
    fn pending(&self) -> u64 {
        self.counts()
            .pending()
            .assured("a unit holds and claims fewer than 2^64 keys at once")
    }

    /// How far the unit has come with its part of the transition.
    fn counts(&self) -> UnitPartitionCounts {
        UnitPartitionCounts {
            held: u64::try_from(self.misplaced.len())
                .assured("a unit holds fewer keys than its address space has bytes"),
            claiming: self.claiming,
            waiting: self.waiting,
            claimed: self.claimed,
        }
    }
}

/// Every local unit's published holdings, by unit, and the announcement of each change to them.
/// Each unit's owner registers once, republishes through the handle it keeps, and withdraws only its
/// own registration, so a successor owner of the same unit keeps the one it made.
pub(in crate::runtime) struct PartitionHoldingsRegistry {
    units: DashMap<DomainNodeUnitRef, Arc<ArcSwap<UnitHoldings>>, ahash::RandomState>,
    /// Advances after every registration, publication and withdrawal. A question that waits for
    /// what units publish marks it seen before it reads them, so a change after that read wakes it.
    changes: watch::Sender<()>,
    /// The number the next start of a unit's part in a transition takes on this node.
    starts: AtomicU64,
    /// The revision the last registration or publication took.
    revisions: AtomicU64,
}

impl Default for PartitionHoldingsRegistry {
    fn default() -> Self {
        let (changes, _) = watch::channel(());
        Self {
            units: DashMap::default(),
            changes,
            starts: AtomicU64::new(0),
            revisions: AtomicU64::new(0),
        }
    }
}

impl PartitionHoldingsRegistry {
    /// Publishes `holdings` as `unit`'s, in place of whatever an earlier owner of the unit
    /// published, and returns the handle the owner republishes through.
    fn register(
        &self,
        unit: DomainNodeUnitRef,
        mut holdings: UnitHoldings,
    ) -> Arc<ArcSwap<UnitHoldings>> {
        holdings.revision = self.next_revision();
        let published = Arc::new(ArcSwap::from_pointee(holdings));
        self.units.insert(unit, published.clone());
        self.changes.send_replace(());
        published
    }

    /// The number of a start of a unit's part in a transition that happens now. One unit's owner
    /// ends before the next one begins, so the numbers of one unit's starts ascend, which is all
    /// that anyone compares.
    fn next_start(&self) -> u64 {
        self.starts.fetch_add(1, Ordering::Relaxed)
    }

    /// Replaces what `published`, a unit's registration, publishes with `holdings`.
    fn publish(&self, published: &ArcSwap<UnitHoldings>, mut holdings: UnitHoldings) {
        holdings.revision = self.next_revision();
        published.store(StdArc::new(holdings));
        self.changes.send_replace(());
    }

    /// A revision newer than every one a publication took before.
    fn next_revision(&self) -> u64 {
        self.revisions
            .fetch_add(1, Ordering::Relaxed)
            .checked_add(1)
            .assured("a node publishes fewer than 2^64 unit holdings")
    }

    /// What `unit` publishes on this node, as one value that changes with every registration,
    /// publication and withdrawal of its holdings.
    pub(super) fn revision_of(&self, unit: &DomainNodeUnitRef) -> UnitHoldingsRevision {
        match self.get(unit) {
            Some(holdings) => UnitHoldingsRevision::Published {
                revision: holdings.revision,
            },
            None => UnitHoldingsRevision::Unpublished,
        }
    }

    /// The announcements of every change to what this node's units publish. A waiter marks them
    /// seen before it reads what it waits for.
    pub(super) fn subscribe(&self) -> watch::Receiver<()> {
        self.changes.subscribe()
    }

    /// Withdraws `published` from `unit`, unless a successor owner of the unit replaced it.
    fn withdraw(&self, unit: &DomainNodeUnitRef, published: &Arc<ArcSwap<UnitHoldings>>) {
        let withdrawn = self
            .units
            .remove_if(unit, |_, registered| Arc::ptr_eq(registered, published));
        if withdrawn.is_some() {
            self.changes.send_replace(());
        }
    }

    /// Re-registers a surviving owner's `published` handle for `unit` after a failed successor
    /// replaced and withdrew it. Does not change the keys-pending gauge, because the surviving
    /// publication was never dropped.
    fn restore(&self, unit: DomainNodeUnitRef, published: &Arc<ArcSwap<UnitHoldings>>) {
        if self
            .units
            .get(&unit)
            .is_some_and(|registered| Arc::ptr_eq(registered.value(), published))
        {
            return;
        }
        let mut holdings = UnitHoldings::clone(&published.load());
        holdings.revision = self.next_revision();
        published.store(StdArc::new(holdings));
        self.units.insert(unit, published.clone());
        self.changes.send_replace(());
    }

    /// What each unit of `asked` publishes for `parametrizer` in `epoch`, in `asked`'s order. A unit
    /// that publishes nothing in that epoch on this node is absent.
    fn reading(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        epoch: PartitionEpochNumber,
        asked: &[NodeUnitRef],
    ) -> PartitionTransitionDrainStatus {
        let mut units = Vec::with_capacity(asked.len());
        for unit in asked {
            let registered = DomainNodeUnitRef::new(unit.node.clone().in_domain(domain), unit.unit);
            let Some(holdings) = self.get(&registered) else {
                continue;
            };
            if &holdings.parametrizer != parametrizer || holdings.epoch != epoch {
                continue;
            }
            units.push(UnitPartitionHoldings {
                entity: unit.node.clone(),
                unit: unit.unit,
                counts: holdings.counts(),
            });
        }
        PartitionTransitionDrainStatus { units }
    }

    /// Waits until every unit of `asked` publishes holdings for `parametrizer` in `epoch` that name
    /// no key held, claimed or waited for outside their partition, and returns them. A unit that has
    /// published nothing in the epoch yet is waited for like one that still holds a key. Only the
    /// registry's own changes wake the wait, and a wait that is dropped leaves nothing registered.
    async fn settled(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        epoch: PartitionEpochNumber,
        asked: &[NodeUnitRef],
    ) -> PartitionTransitionDrainStatus {
        let mut changes = self.changes.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            // Marked seen before the units are read, so a change after the read wakes the wait.
            changes.mark_unchanged();
            let reading = self.reading(domain, parametrizer, epoch, asked);
            if reading.settles(asked) {
                return reading;
            }
            changes.changed().await.verified(
                "the waiting question borrows the registry, which keeps the sender it subscribed \
                 to",
            );
        }
    }

    /// What `unit` publishes in `epoch`, once an owner of it does on this node. Only the registry's
    /// own changes wake the wait, and a wait that is dropped leaves nothing registered.
    async fn published_in(
        &self,
        unit: &DomainNodeUnitRef,
        epoch: PartitionEpochNumber,
    ) -> StdArc<UnitHoldings> {
        let mut changes = self.changes.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            // Marked seen before the unit is read, so a change after the read wakes the wait.
            changes.mark_unchanged();
            if let Some(holdings) = self.get(unit)
                && holdings.epoch == epoch
            {
                return holdings;
            }
            changes.changed().await.verified(
                "the waiting reader borrows the registry, which keeps the sender it subscribed to",
            );
        }
    }

    /// How many questions wait on the registry's changes.
    #[cfg(all(test, feature = "shuttle"))]
    fn waiting_questions(&self) -> usize {
        self.changes.receiver_count()
    }

    /// What `unit` publishes, when an owner of it does on this node.
    fn get(&self, unit: &DomainNodeUnitRef) -> Option<StdArc<UnitHoldings>> {
        let published = self.units.get(unit)?;
        Some(published.value().load_full())
    }

    /// The next key after `after` that `unit` holds outside its partition in `epoch`, in
    /// fingerprint order.
    pub(super) fn next_misplaced(
        &self,
        unit: &DomainNodeUnitRef,
        epoch: PartitionEpochNumber,
        after: Option<BranchKeyFingerprint>,
    ) -> Option<(BranchKeyFingerprint, BranchKey)> {
        let holdings = self.get(unit)?;
        if holdings.epoch != epoch {
            return None;
        }
        let (fingerprint, held) = holdings.misplaced_after(after).next()?;
        Some((*fingerprint, held.key.clone()))
    }

    /// Whether `unit` still holds the key of `fingerprint` outside its partition in `epoch`.
    pub(super) fn misplaces(
        &self,
        unit: &DomainNodeUnitRef,
        epoch: PartitionEpochNumber,
        fingerprint: &BranchKeyFingerprint,
    ) -> bool {
        match self.get(unit) {
            Some(holdings) => {
                holdings.epoch == epoch
                    && holdings
                        .misplaced
                        .get(fingerprint)
                        .is_some_and(MisplacedKey::is_claimable)
            }
            None => false,
        }
    }

    /// Whether `unit` takes part in the transition of `epoch` on this node, which it does from the
    /// first holdings it publishes in that epoch.
    pub(super) fn takes_part(&self, unit: &DomainNodeUnitRef, epoch: PartitionEpochNumber) -> bool {
        match self.get(unit) {
            Some(holdings) => holdings.epoch == epoch,
            None => false,
        }
    }

    /// The holdings every unit of `parametrizer`'s entities in `domain` publishes in `epoch`.
    fn holdings_in(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        epoch: PartitionEpochNumber,
    ) -> Vec<UnitPartitionHoldings> {
        let mut answered = Vec::new();
        for entry in self.units.iter() {
            let unit = entry.key();
            if &unit.entity.domain != domain {
                continue;
            }
            let holdings = entry.value().load();
            if &holdings.parametrizer != parametrizer || holdings.epoch != epoch {
                continue;
            }
            answered.push(UnitPartitionHoldings {
                entity: unit.entity.node.clone(),
                unit: unit.unit,
                counts: holdings.counts(),
            });
        }
        answered.sort_unstable_by(|left, right| {
            left.entity
                .cmp(&right.entity)
                .then_with(|| left.unit.cmp(&right.unit))
        });
        answered
    }
}

/// The holdings one unit's owner publishes, withdrawn when the owner ends. What it publishes is
/// also counted in the node's keys-pending gauge of the unit's branch, and withdrawn from it with
/// the publication.
pub(super) struct UnitHoldingsPublication {
    /// Held weakly: a parametrizer partition's owner in transition keeps its publication in the
    /// node's own state, so a strong handle would keep that state, its database included, alive
    /// after the node ends.
    runtime: WeakRuntime,
    unit: DomainNodeUnitRef,
    published: Arc<ArcSwap<UnitHoldings>>,
}

impl UnitHoldingsPublication {
    /// Publishes `holdings` as the holdings of `unit` on this node, replacing whatever an owner
    /// of the same unit published before.
    pub(super) fn register(
        runtime: &Runtime,
        unit: DomainNodeUnitRef,
        holdings: UnitHoldings,
    ) -> Self {
        runtime.observe_partition_keys_pending(
            &unit.entity.domain,
            &holdings.parametrizer,
            0,
            holdings.pending(),
        );
        let published = runtime
            .inner
            .partition_holdings
            .register(unit.clone(), holdings);
        Self {
            runtime: runtime.downgrade(),
            unit,
            published,
        }
    }

    /// Replaces the published holdings with `holdings`. Once the node's state has ended nothing
    /// reads them, so nothing is published.
    pub(super) fn publish(&self, holdings: UnitHoldings) {
        let Some(runtime) = self.runtime.upgrade() else {
            return;
        };
        let was_settled = self.published.load().counts().is_settled();
        let counts = holdings.counts();
        if was_settled != counts.is_settled() {
            debug!(
                unit = ?self.unit,
                parametrizer = holdings.parametrizer.as_str(),
                epoch = holdings.epoch.get(),
                held = counts.held,
                claiming = counts.claiming,
                waiting = counts.waiting,
                claimed = counts.claimed,
                settled = counts.is_settled(),
                "a unit's partition transition holdings changed"
            );
        }
        let before = self.published.load().pending();
        runtime.observe_partition_keys_pending(
            &self.unit.entity.domain,
            &holdings.parametrizer,
            before,
            holdings.pending(),
        );
        runtime
            .inner
            .partition_holdings
            .publish(&self.published, holdings);
    }

    /// The keys the unit publishes now as held outside their partition.
    fn misplaced(&self) -> MisplacedKeys {
        self.published.load().misplaced.clone()
    }

    /// Once the local store lacks a key, a claimant must not try to take that copy. Its replicas
    /// may still restore the key, so it continues to count toward transition retirement.
    fn observe_stored(&self, revision: u64) {
        let mut holdings = UnitHoldings::clone(&self.published.load());
        let mut changed = false;
        for (_, entry) in holdings.misplaced.iter_mut() {
            if let HoldingStatus::AwaitLocalSave {
                revision: pending,
                offer,
            } = entry.status
                && pending <= revision
            {
                entry.status = HoldingStatus::AwaitReplica {
                    revision: pending,
                    offer,
                };
                changed = true;
            }
        }
        if changed {
            self.publish(holdings);
        }
    }

    /// A claimant's replicas now hold these keys, so their removal may be offered promptly.
    fn allow_removal_offer(&self, keys: impl IntoIterator<Item = BranchKeyFingerprint>) {
        let mut holdings = UnitHoldings::clone(&self.published.load());
        let mut changed = false;
        for key in keys {
            let Some(entry) = holdings.misplaced.get_mut(&key) else {
                continue;
            };
            match entry.status {
                HoldingStatus::AwaitLocalSave {
                    revision,
                    offer: ForgetOffer::AwaitClaimant,
                } => {
                    entry.status = HoldingStatus::AwaitLocalSave {
                        revision,
                        offer: ForgetOffer::Ready,
                    };
                    changed = true;
                }
                HoldingStatus::AwaitReplica {
                    revision,
                    offer: ForgetOffer::AwaitClaimant,
                } => {
                    entry.status = HoldingStatus::AwaitReplica {
                        revision,
                        offer: ForgetOffer::Ready,
                    };
                    changed = true;
                }
                HoldingStatus::Present
                | HoldingStatus::AwaitLocalSave {
                    offer: ForgetOffer::Ready,
                    ..
                }
                | HoldingStatus::AwaitReplica {
                    offer: ForgetOffer::Ready,
                    ..
                } => {}
            }
        }
        if changed {
            self.publish(holdings);
        }
    }

    /// A full-state offer may remove several keys at once, so every pending removal must be safe.
    /// A settled request may need a new offer even when this copy already lacks its key: an
    /// assigned replica can still hold the older state until it receives that offer.
    fn may_offer_removals(&self, settled_request: bool) -> bool {
        let mut pending = settled_request;
        for entry in self.published.load().misplaced.values() {
            match entry.status {
                HoldingStatus::Present => {}
                HoldingStatus::AwaitLocalSave {
                    offer: ForgetOffer::Ready,
                    ..
                }
                | HoldingStatus::AwaitReplica {
                    offer: ForgetOffer::Ready,
                    ..
                } => pending = true,
                HoldingStatus::AwaitLocalSave {
                    offer: ForgetOffer::AwaitClaimant,
                    ..
                }
                | HoldingStatus::AwaitReplica {
                    offer: ForgetOffer::AwaitClaimant,
                    ..
                } => return false,
            }
        }
        pending
    }

    /// Lifts `AwaitClaimant` on every pending forgotten entry for which `allow` returns `true`,
    /// publishing once if any entry changed.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the holder evaluates each pending forgotten key against its own runtime \
                      state"
        )
    )]
    fn allow_removal_offer_if(
        &self,
        mut allow: impl FnMut(&BranchKey, Option<u64>, u64, ForgetOffer) -> bool,
    ) {
        let published = self.published.load();
        let mut updated: Option<UnitHoldings> = None;
        for (fingerprint, entry) in published.misplaced.iter() {
            let (revision, offer) = match entry.status {
                HoldingStatus::Present => continue,
                HoldingStatus::AwaitLocalSave { revision, offer }
                | HoldingStatus::AwaitReplica { revision, offer } => (revision, offer),
            };
            if !allow(&entry.key, entry.incarnation, revision, offer) {
                continue;
            }
            if offer != ForgetOffer::AwaitClaimant {
                continue;
            }
            let holdings = updated.get_or_insert_with(|| UnitHoldings::clone(&published));
            if let Some(target) = holdings.misplaced.get_mut(fingerprint) {
                target.status = match target.status {
                    HoldingStatus::AwaitLocalSave {
                        revision,
                        offer: ForgetOffer::AwaitClaimant,
                    } => HoldingStatus::AwaitLocalSave {
                        revision,
                        offer: ForgetOffer::Ready,
                    },
                    HoldingStatus::AwaitReplica {
                        revision,
                        offer: ForgetOffer::AwaitClaimant,
                    } => HoldingStatus::AwaitReplica {
                        revision,
                        offer: ForgetOffer::Ready,
                    },
                    other => other,
                };
            }
        }
        if let Some(holdings) = updated {
            self.publish(holdings);
        }
    }

    /// Ends the publication of `key` alone.
    fn withdraw(&self, key: &BranchKeyFingerprint) {
        let mut holdings = UnitHoldings::clone(&self.published.load());
        holdings.misplaced.remove(key);
        self.publish(holdings);
    }

    /// End the publication of ordinary removals while a separate forget still waits for replicas.
    fn withdraw_removed(&self, keys: &[BranchKeyFingerprint]) {
        if keys.is_empty() {
            return;
        }
        let mut holdings = UnitHoldings::clone(&self.published.load());
        for key in keys {
            holdings.misplaced.remove(key);
        }
        self.publish(holdings);
    }

    /// Re-registers this publication in the node's holdings registry if a failed successor replaced
    /// and withdrew it while this owner survived rollback.
    pub(super) fn restore(&self) {
        let Some(runtime) = self.runtime.upgrade() else {
            return;
        };
        runtime
            .inner
            .partition_holdings
            .restore(self.unit.clone(), &self.published);
    }

    /// Counts `keys` claimed into the unit in the node's claimed counter of its parametrizer.
    fn observe_claimed(&self, parametrizer: &ParametrizerName, keys: u64) {
        let Some(runtime) = self.runtime.upgrade() else {
            return;
        };
        let dispatcher = runtime.inner.remote_dispatcher.load();
        runtime
            .inner
            .metrics
            .observe_parametrizer_partition_keys_claimed(
                &self.unit.entity.domain,
                parametrizer,
                dispatcher
                    .as_deref()
                    .map(super::RemoteDispatcher::local_node_id),
                keys,
            );
    }
}

impl Drop for UnitHoldingsPublication {
    fn drop(&mut self) {
        // The node's state ended with its registry and its gauges, so nothing is left to withdraw.
        let Some(runtime) = self.runtime.upgrade() else {
            return;
        };
        // A successor owner of the same unit may have registered already; only this owner's own
        // publication is withdrawn.
        let published = &self.published;
        runtime
            .inner
            .partition_holdings
            .withdraw(&self.unit, published);
        let withdrawn = published.load();
        runtime.observe_partition_keys_pending(
            &self.unit.entity.domain,
            &withdrawn.parametrizer,
            withdrawn.pending(),
            0,
        );
    }
}

impl Runtime {
    /// What `unit` holds while its parametrizer's keys move, once a task of the unit on this node
    /// has published it.
    pub(super) fn unit_holdings(&self, unit: &DomainNodeUnitRef) -> Option<StdArc<UnitHoldings>> {
        self.inner.partition_holdings.get(unit)
    }

    /// Moves this node's keys-pending gauge of `branch` from a unit's `before` to its `after`.
    fn observe_partition_keys_pending(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        before: u64,
        after: u64,
    ) {
        if before == after {
            return;
        }
        let before = i64::try_from(before).assured("a unit holds fewer than 2^63 keys");
        let after = i64::try_from(after).assured("a unit holds fewer than 2^63 keys");
        let delta = after
            .checked_sub(before)
            .assured("two counts below 2^63 differ by less than 2^63");
        let dispatcher = self.inner.remote_dispatcher.load();
        self.inner.metrics.add_parametrizer_partition_keys_pending(
            domain,
            parametrizer,
            dispatcher
                .as_deref()
                .map(super::RemoteDispatcher::local_node_id),
            delta,
        );
    }

    /// Records the partition epoch every parametrizer of `revision` executes in on this node.
    pub(super) fn observe_partition_epochs(
        &self,
        domain: &DomainName,
        revision: &super::ExecutionRevision,
    ) {
        let dispatcher = self.inner.remote_dispatcher.load();
        let node = dispatcher
            .as_deref()
            .map(super::RemoteDispatcher::local_node_id);
        let mut parametrizers = std::collections::BTreeSet::new();
        for relay in revision.activation.relays.values() {
            if let Some(parametrizer) = relay.parametrization.parametrizer() {
                parametrizers.insert(parametrizer);
            }
        }
        for parametrizer in parametrizers {
            let epoch = match revision.partition_epochs.get(parametrizer) {
                Some(epoch) => epoch.number,
                None => PartitionEpochNumber::FIRST,
            };
            self.inner
                .metrics
                .set_parametrizer_partition_epoch(domain, parametrizer, node, epoch);
        }
    }
}

/// The holdings one unit keeps and publishes while its parametrizer moves keys between units: the
/// keys it holds outside their partition and the keys it claimed in the epoch.
///
/// A key the unit forgot for its claimant stays published until its assigned replicas have stored
/// state without it, because a crash before that can bring the key back here. So a claimant that
/// starts again still finds the unit in its catalog, and the transition cannot retire while a
/// promoted replica could undo a forget. A key that input confirmed as the unit's own leaves the
/// publication at once, whatever the unit forgot beside it.
pub(super) struct HoldingsTracker {
    parametrizer: ParametrizerName,
    epoch: PartitionEpochNumber,
    start: HolderStart,
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    misplaced: MisplacedKeys,
    /// The newest revision without keys this unit forgot, until its assigned replicas confirm it.
    unreplicated: Option<u64>,
    claimed: u64,
    publication: UnitHoldingsPublication,
}

impl HoldingsTracker {
    /// Begins tracking `unit`, which holds `held` under `transition`, and publishes what it holds
    /// outside its partition.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the owner supplies an iterator over the keys of its own branch registry"
        )
    )]
    pub(super) fn begin(
        runtime: &Runtime,
        unit: DomainNodeUnitRef,
        transition: &UnitPartitionTransition,
        held: impl IntoIterator<Item = (Option<BranchKey>, InheritedCopyStanding)>,
    ) -> Self {
        Self::begin_with_given(runtime, unit, transition, held, std::iter::empty())
    }

    /// Begins tracking a processor unit's branches with their incarnations, so the holder can tell
    /// whether a locally-forgotten key's branch has ended everywhere.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the owner supplies an iterator over the entries of its own branch registry"
        )
    )]
    pub(super) fn begin_branches(
        runtime: &Runtime,
        unit: DomainNodeUnitRef,
        transition: &UnitPartitionTransition,
        held: impl IntoIterator<Item = (Option<BranchKey>, Option<u64>, InheritedCopyStanding)>,
    ) -> Self {
        Self::begin_entries(runtime, unit, transition, held, std::iter::empty())
    }

    /// Begins tracking `unit`, which holds `held` under `transition` and already gave `given` away
    /// before this owner began, and publishes what it holds outside its partition.
    ///
    /// A key whose stored handle already proves its place in this unit under the current inherited
    /// partition epoch is settled here and is never published as misplaced after a restart, planned
    /// move, or failover.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the owner supplies iterators over the keys of its own branch registry"
        )
    )]
    pub(super) fn begin_with_given(
        runtime: &Runtime,
        unit: DomainNodeUnitRef,
        transition: &UnitPartitionTransition,
        held: impl IntoIterator<Item = (Option<BranchKey>, InheritedCopyStanding)>,
        given: impl IntoIterator<Item = (BranchKey, GivenKey)>,
    ) -> Self {
        Self::begin_entries(
            runtime,
            unit,
            transition,
            held.into_iter()
                .map(|(key, standing)| (key, None, standing)),
            given,
        )
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the owner supplies iterators over the keys of its own branch registry"
        )
    )]
    fn begin_entries(
        runtime: &Runtime,
        unit: DomainNodeUnitRef,
        transition: &UnitPartitionTransition,
        held: impl IntoIterator<Item = (Option<BranchKey>, Option<u64>, InheritedCopyStanding)>,
        given: impl IntoIterator<Item = (BranchKey, GivenKey)>,
    ) -> Self {
        let mut misplaced = MisplacedKeys::new();
        for (key, incarnation, standing) in held {
            if !transition.misplaces(&key) {
                continue;
            }
            if let Some(concrete) = key.as_ref()
                && transition.current.is_inherited()
                && transition.shows_place_here(concrete)
            {
                continue;
            }
            if let (Some(concrete), Some(target)) = (key.as_ref(), transition.target_of(&key)) {
                misplaced.insert(
                    concrete.fingerprint(),
                    MisplacedKey {
                        key: concrete.clone(),
                        incarnation,
                        standing,
                        target,
                        status: HoldingStatus::Present,
                    },
                );
            }
        }
        for (key, given) in given {
            let Some(entry) = misplaced.get_mut(&key.fingerprint()) else {
                continue;
            };
            if matches!(
                entry.target,
                KeyPartitionTarget::Unknown | KeyPartitionTarget::Given(_)
            ) {
                entry.target = KeyPartitionTarget::Given(given);
            }
        }
        let start = runtime.next_holder_start(&unit);
        let publication = UnitHoldingsPublication::register(
            runtime,
            unit,
            UnitHoldings {
                parametrizer: transition.parametrizer.clone(),
                epoch: transition.epoch,
                start,
                misplaced: misplaced.clone(),
                claimed: 0,
                claiming: 0,
                waiting: 0,
                revision: 0,
            },
        );
        Self {
            parametrizer: transition.parametrizer.clone(),
            epoch: transition.epoch,
            start,
            misplaced,
            unreplicated: None,
            claimed: 0,
            publication,
        }
    }

    /// Whether the unit holds a key outside its partition.
    pub(super) fn holds_misplaced(&self) -> bool {
        !self.misplaced.is_empty()
    }

    /// Re-registers this tracker's publication after a failed successor was rolled back.
    pub(super) fn restore_registration(&self) {
        self.publication.restore();
    }

    /// Which start of the unit's part in the transition this is. A key the unit releases carries
    /// it, so its claimant knows which of the unit's owners gave the key's state away.
    pub(super) fn start(&self) -> HolderStart {
        self.start
    }

    pub(super) fn needs_confirmation(&self, key: &Option<BranchKey>) -> bool {
        match key {
            Some(key) => self.misplaced.contains_key(&key.fingerprint()),
            None => false,
        }
    }

    /// Notes that the unit gave `key`, which it holds outside its partition, as `given` says, so
    /// that the claimant's catalog names the key from the next publication on. Returns whether that
    /// is news: where the count decides a key's place, the claimant was known before it asked.
    pub(super) fn gave(&mut self, key: &BranchKey, given: GivenKey) -> bool {
        let Some(misplaced) = self.misplaced.get_mut(&key.fingerprint()) else {
            return false;
        };
        let target = KeyPartitionTarget::Given(given);
        match misplaced.target {
            KeyPartitionTarget::Known(_) => false,
            KeyPartitionTarget::Unknown | KeyPartitionTarget::Given(_) => {
                std::mem::replace(&mut misplaced.target, target) != target
            }
        }
    }

    /// Notes that the unit holds `key` for whichever unit gets the next input of it. That can be
    /// this one, whose input then confirms the key here.
    pub(super) fn hold_unplaced(&mut self, key: &BranchKey, standing: InheritedCopyStanding) {
        self.misplaced.insert(
            key.fingerprint(),
            MisplacedKey {
                key: key.clone(),
                incarnation: None,
                standing,
                target: KeyPartitionTarget::Unknown,
                status: HoldingStatus::Present,
            },
        );
    }

    /// Where `key`, which the unit holds outside its partition, goes to.
    pub(super) fn target_of(&self, key: &BranchKey) -> Option<KeyPartitionTarget> {
        self.misplaced
            .get(&key.fingerprint())
            .map(|misplaced| misplaced.target)
    }

    /// Whether the state the unit has for `key` under `transition` is its own, whatever other units
    /// have for the key. That takes a record: until one of a key that inherits its partition
    /// arrives, a unit holds what it brought along from before its task began for a unit yet to be
    /// found.
    pub(super) fn owns(
        &self,
        transition: &UnitPartitionTransition,
        key: &Option<BranchKey>,
    ) -> bool {
        transition.needs_key_lookup() && !self.needs_confirmation(key)
    }

    /// Notes that `key` goes on in this unit, as its input showed. No other unit may find it here
    /// any more, so its publication ends now, even if its former, outdated copy was still
    /// published while that copy's removal waited for replicas.
    pub(super) fn confirmed_here(&mut self, key: &Option<BranchKey>) {
        let Some(key) = key else {
            return;
        };
        let fingerprint = key.fingerprint();
        let held_outside = self.misplaced.remove(&fingerprint).is_some();
        if self.unreplicated.is_some()
            && (held_outside || self.publication.misplaced().contains_key(&fingerprint))
        {
            self.publication.withdraw(&fingerprint);
            // Every live key stays published, while pending removals add entries to the
            // publication. Equal lengths mean no removal still waits for a replica.
            if self.publication.misplaced().len() == self.misplaced.len() {
                self.unreplicated = None;
            }
        }
    }

    /// Whether `claim.copy`, which the unit of `transition` holds of `claim.key`'s state, stays
    /// here for this unit, stays for another partition besides `claim.claimant`, or may be
    /// released or forgotten for `claim.claimant` on `claim.step`.
    ///
    /// Records of a key that inherits its partition can reach two or more partitions while the
    /// external partitions change. When the one the key left reads an older record first, it goes
    /// on with the key's branch, and its table says so before that record reaches this unit. When a
    /// second partition took the branch over across two growths, its table says so before its
    /// record reaches that partition's unit. A different claimant that asks for the state
    /// meanwhile, or tells this unit to forget it, takes nothing away; for a copy belonging to
    /// another partition, this unit keeps it listed so that partition can still locate and claim
    /// it.
    ///
    /// Input can also have confirmed the key here already. A forget that arrives long after its
    /// claim, because its first request failed or a backup held it back, then no longer means what
    /// the unit holds: an older record brought the key back. The unit's own partition names the key
    /// again; its table shows a branch it gave away as released, or not at all. The branch that runs
    /// here also has to be the named one: a timer's record can have resumed the one the claimant
    /// took over. A row has no lifetime. A table this node does not know decides nothing, so the
    /// unit forgets nothing by it, and a claimant that asks for the state looks at the table itself.
    pub(super) fn keeps(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        claim: HeldKeyClaim<'_>,
    ) -> HeldCopyDisposition {
        if !transition.needs_key_lookup() {
            return HeldCopyDisposition::ForClaimant;
        }
        if self.misplaced.contains_key(&claim.key.fingerprint()) {
            return runtime.copy_disposition_for_claimant(
                domain,
                transition,
                claim.claimant,
                claim.key,
                claim.copy,
            );
        }
        let named = match runtime.transition_branch_incarnation(domain, transition, claim.key) {
            Ok(Some(named)) => named,
            Ok(None) => return HeldCopyDisposition::ForClaimant,
            Err(_) => {
                return match claim.step {
                    PartitionClaimStep::Forget(_) => HeldCopyDisposition::KeptForAnother,
                    PartitionClaimStep::Release => HeldCopyDisposition::ForClaimant,
                };
            }
        };
        let matches = match claim.copy {
            HeldCopy::Branch(incarnation) => incarnation == named,
            HeldCopy::Reached | HeldCopy::Former => true,
        };
        if matches {
            HeldCopyDisposition::KeptHere
        } else {
            HeldCopyDisposition::ForClaimant
        }
    }

    /// Counts one key claimed into this unit.
    pub(super) fn claimed_one(&mut self) {
        self.claimed(1);
    }

    /// Counts `keys` claimed into this unit.
    pub(super) fn claimed(&mut self, keys: usize) {
        let keys = u64::try_from(keys).assured("a unit claims fewer keys at once than 2^64");
        self.claimed = self
            .claimed
            .checked_add(keys)
            .assured("a unit claims fewer than 2^64 keys in one epoch");
        self.publication.observe_claimed(&self.parametrizer, keys);
    }

    /// Drops `keys`, which this unit no longer holds, and reports whether it counted any of them.
    pub(super) fn withdraw(&mut self, keys: &[BranchKey]) -> bool {
        let mut published: Option<UnitHoldings> = None;
        let mut counted = false;
        for key in keys {
            let fingerprint = key.fingerprint();
            if self.misplaced.remove(&fingerprint).is_some() {
                counted = true;
                if self.unreplicated.is_some() {
                    let holdings = published.get_or_insert_with(|| {
                        UnitHoldings::clone(&self.publication.published.load())
                    });
                    holdings.misplaced.remove(&fingerprint);
                }
            }
        }
        if let Some(holdings) = published {
            self.publication.publish(holdings);
            return false;
        }
        counted
    }

    /// Drops every key `holds` says this unit no longer holds, and reports whether any was.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the owner's predicate reads only its own branch registry, \
                                   which it holds exclusively")
    )]
    pub(super) fn retain(&mut self, holds: impl Fn(&BranchKey) -> bool) -> bool {
        // Ordinary removals leave the publication even while another key waits for replicas.
        if self.unreplicated.is_some() {
            drop(self.take_missing(holds, true));
            return false;
        }
        !self.take_missing(holds, false).is_empty()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the predicate reads only this owner's branch registry")
    )]
    fn take_missing(
        &mut self,
        holds: impl Fn(&BranchKey) -> bool,
        withdraw_published: bool,
    ) -> Vec<BranchKeyFingerprint> {
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let mut gone = Vec::new();
        for (fingerprint, misplaced) in self.misplaced.iter() {
            if !holds(&misplaced.key) {
                gone.push(*fingerprint);
            }
        }
        for fingerprint in &gone {
            self.misplaced.remove(fingerprint);
        }
        if withdraw_published {
            self.publication.withdraw_removed(&gone);
        }
        gone
    }

    /// Drops those of the `forgotten` keys that `holds` says this unit no longer holds, which its
    /// state lacks since `revision`, but goes on publishing them until its assigned replicas
    /// confirm that revision or a newer one.
    ///
    /// Any other key that is gone by now ended here for good, and leaves with the next
    /// [`Self::retain`]. No claimant has asked this unit to forget it. If its removal waited like
    /// that of a forgotten key, only such a request would let the replicas hear of either before the
    /// unit's next regular save, and none may ever come.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the owner names the keys of one forget, and its predicate \
                                   reads only its own branch registry, which it holds \
                                   exclusively")
    )]
    pub(super) fn leave_once_replicated(
        &mut self,
        revision: u64,
        forgotten: impl IntoIterator<Item = BranchKeyFingerprint>,
        holds: impl Fn(&BranchKey) -> bool,
    ) {
        let mut published: Option<UnitHoldings> = None;
        for fingerprint in forgotten {
            let Some(misplaced) = self.misplaced.get(&fingerprint) else {
                continue;
            };
            if holds(&misplaced.key) {
                continue;
            }
            self.misplaced.remove(&fingerprint);
            let holdings = published
                .get_or_insert_with(|| UnitHoldings::clone(&self.publication.published.load()));
            holdings.give_up(&fingerprint, revision);
        }
        let Some(holdings) = published else {
            return;
        };
        self.unreplicated = Some(match self.unreplicated {
            Some(previous) => previous.max(revision),
            None => revision,
        });
        self.publication.publish(holdings);
    }

    pub(super) fn observe_stored(&self, revision: u64) {
        if self.unreplicated.is_some() {
            self.publication.observe_stored(revision);
        }
    }

    pub(super) fn allow_removal_offer(&self, keys: impl IntoIterator<Item = BranchKeyFingerprint>) {
        self.publication.allow_removal_offer(keys);
    }

    pub(super) fn may_offer_removals(&self, settled_request: bool) -> bool {
        if !settled_request && self.unreplicated.is_none() {
            return false;
        }
        self.publication.may_offer_removals(settled_request)
    }

    /// Lifts `AwaitClaimant` on every pending forgotten entry for which `allow` returns `true`.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the holder evaluates each pending forgotten key against its own runtime \
                      state"
        )
    )]
    pub(super) fn allow_removal_offer_if(
        &self,
        allow: impl FnMut(&BranchKey, Option<u64>, u64, ForgetOffer) -> bool,
    ) {
        if self.unreplicated.is_none() {
            return;
        }
        self.publication.allow_removal_offer_if(allow);
    }

    /// Whether any forgotten key still awaits confirmation by the holder's assigned replicas.
    pub(super) fn has_pending_forgotten(&self) -> bool {
        self.unreplicated.is_some()
    }

    /// The newest locally-saved removal revision still awaiting confirmation by the holder's
    /// assigned replicas, if any.
    pub(super) fn unreplicated_revision(&self) -> Option<u64> {
        self.unreplicated
    }

    /// Notes that the unit and its assigned replicas hold `revision`. Returns whether that ends
    /// the publication of keys the unit forgot, so its holdings are published again.
    pub(super) fn observe_replicated(&mut self, revision: u64) -> bool {
        match self.unreplicated {
            Some(unreplicated) if unreplicated <= revision => {
                self.unreplicated = None;
                true
            }
            Some(_) | None => false,
        }
    }

    /// Publishes the unit's holdings with `claiming` claims in flight and `waiting` keys whose input
    /// waits for the unit to find or claim them.
    pub(super) fn publish(&self, claiming: usize, waiting: usize) {
        self.publish_with_keys(&[], claiming, waiting);
    }

    /// Publishes one newly held or newly given key beside removals whose replicas are still behind.
    /// Only one key changes before each such publication, so it updates the persistent map by key
    /// without scanning every branch in the unit.
    pub(super) fn publish_key(&self, key: &BranchKey, claiming: usize, waiting: usize) {
        self.publish_with_keys(std::slice::from_ref(key), claiming, waiting);
    }

    /// Publishes keys from a continuing partition together when it brings earlier claims forward.
    /// The keys the previous publication retains for replica confirmation stay visible.
    pub(super) fn publish_keys<'a>(
        &self,
        keys: impl IntoIterator<Item = &'a BranchKey>,
        claiming: usize,
        waiting: usize,
    ) {
        self.publish_with_keys(keys, claiming, waiting);
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the iterator is a fixed slice or this parametrizer \
                                   partition's borrowed key table; advancing it only reads \
                                   partition-owned keys")
    )]
    fn publish_with_keys<'a>(
        &self,
        changed: impl IntoIterator<Item = &'a BranchKey>,
        claiming: usize,
        waiting: usize,
    ) {
        let claiming =
            u64::try_from(claiming).assured("a unit claims fewer keys at once than it can address");
        let waiting =
            u64::try_from(waiting).assured("a unit awaits fewer keys at once than it can address");
        let misplaced = match self.unreplicated {
            Some(_) => {
                let mut visible = self.publication.misplaced();
                for key in changed {
                    let fingerprint = key.fingerprint();
                    if let Some(current) = self.misplaced.get(&fingerprint) {
                        visible.insert(fingerprint, current.clone());
                    }
                }
                visible
            }
            None => self.misplaced.clone(),
        };
        self.publication.publish(UnitHoldings {
            parametrizer: self.parametrizer.clone(),
            epoch: self.epoch,
            start: self.start,
            misplaced,
            claimed: self.claimed,
            claiming,
            waiting,
            revision: 0,
        });
    }
}

impl Runtime {
    /// Names a start of `unit`'s part in a transition that happens now on this node.
    ///
    /// The start belongs to this node's own run of the unit. A node that lost the unit and has not
    /// stopped it yet may start its part once more, and that start must not pass for one of the
    /// unit's next owner.
    fn next_holder_start(&self, unit: &DomainNodeUnitRef) -> HolderStart {
        HolderStart {
            lineage: self.run_lineage_of_unit(unit),
            sequence: self.inner.partition_holdings.next_start(),
        }
    }

    /// What `unit` publishes in `epoch`, once an owner of it does on this node.
    pub(super) async fn unit_holdings_in(
        &self,
        unit: &DomainNodeUnitRef,
        epoch: PartitionEpochNumber,
    ) -> StdArc<UnitHoldings> {
        self.inner
            .partition_holdings
            .published_in(unit, epoch)
            .await
    }

    /// The holdings `units` publish for `parametrizer` in `epoch`, once none of them holds, claims or
    /// waits for a key outside its partition: a leader's question about the units this node runs of a
    /// partition transition.
    pub(crate) async fn settled_partition_holdings(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        epoch: PartitionEpochNumber,
        units: &[NodeUnitRef],
    ) -> PartitionTransitionDrainStatus {
        self.inner
            .partition_holdings
            .settled(domain, parametrizer, epoch, units)
            .await
    }

    /// The holdings every unit of `parametrizer`'s entities this node owns publishes in `epoch`.
    pub(crate) fn partition_transition_holdings(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        epoch: PartitionEpochNumber,
    ) -> Vec<UnitPartitionHoldings> {
        self.inner
            .partition_holdings
            .holdings_in(domain, parametrizer, epoch)
    }

    /// One page of the keys `published` holds that the current count places in `claimant`, or that
    /// their holder gave to it, after `after`, with at most `limit` keys.
    fn partition_catalog_page(
        &self,
        published: &UnitHoldings,
        claimant: Unit,
        after: Option<BranchKeyFingerprint>,
        limit: usize,
    ) -> PartitionCatalogShard {
        let mut keys = Vec::new();
        let frame_bytes = PartitionTransitionRequest::CLASS.payload_limit(self.executor());
        let mut budget = super::branch_key::BranchKeyPageBudget::new(
            frame_bytes,
            std::mem::size_of::<PartitionCatalogEntry>(),
        );
        let mut next = None;
        for (fingerprint, misplaced) in published.all_misplaced_after(after) {
            if misplaced.target.claimant() != Some(claimant) {
                continue;
            }
            if keys.len() == limit || !budget.include(Some(&misplaced.key), keys.len()) {
                next = keys
                    .last()
                    .map(|entry: &PartitionCatalogEntry| entry.key.fingerprint);
                break;
            }
            let status = if misplaced.is_claimable() {
                PartitionCatalogStatus::Claimable
            } else {
                PartitionCatalogStatus::AwaitingReplicaRemoval
            };
            keys.push(PartitionCatalogEntry {
                key: PartitionCatalogKey {
                    fingerprint: *fingerprint,
                    key: misplaced.for_claimant(),
                },
                status,
            });
        }
        PartitionCatalogShard { keys, next }
    }

    /// What the unit `claim` asks publishes here in the claimant's epoch, or nothing once the unit
    /// is a partition whose owner left that epoch's transition, which holds no key for any claimant.
    async fn holdings_for_claimant(
        &self,
        claim: &PartitionClaimSubject,
    ) -> Result<Option<StdArc<UnitHoldings>>, RemoteOperationFailure> {
        let unit =
            DomainNodeUnitRef::new(claim.entity.clone().in_domain(&claim.domain), claim.holder);
        match self.inner.partition_holdings.get(&unit) {
            Some(published) if published.epoch == claim.epoch => return Ok(Some(published)),
            Some(_) => {}
            None => {
                if self.partition_owner_left_transition(claim).await {
                    return Ok(None);
                }
            }
        }
        Err(RemoteOperationFailure::not_ready(
            RemoteOperationSubject::Entity {
                domain: claim.domain.clone(),
                entity: claim.entity.clone(),
            },
        ))
    }

    /// Whether this node can still go back to the count of partitions before the one `claim` is for.
    ///
    /// A node builds the partitions of the next count before it installs the plan that goes by them.
    /// If it cannot install that plan, it goes on with the partitions of the count before, which can
    /// take keys until the node builds the next ones again. So until then the catalog of such a
    /// partition does not name every key it will have. A node without a plan of the domain has no
    /// count to go back to.
    fn may_go_back_before(&self, claim: &PartitionClaimSubject) -> bool {
        let Some(partition) = claim.held_partition() else {
            return false;
        };
        let Some(execution) = self.inner.executions.get(&partition.domain) else {
            return false;
        };
        let installed = execution
            .revision
            .partition_epoch_of(&partition.parametrizer);
        installed < partition.epoch
    }
}

impl Runtime {
    /// Answers one partition-transition request a claimant sent this node.
    pub(crate) async fn answer_partition_transition(
        &self,
        request: PartitionTransitionRequest,
    ) -> Result<PartitionTransitionAnswer, RemoteOperationFailure> {
        match request {
            PartitionTransitionRequest::Locate {
                subject,
                fingerprint,
            } => {
                let Some(holdings) = self.holdings_for_claimant(&subject).await? else {
                    return Ok(PartitionTransitionAnswer::Located(None));
                };
                let Some(held) = holdings.misplaced.get(&fingerprint) else {
                    return Ok(PartitionTransitionAnswer::Located(None));
                };
                if !held.is_claimable() {
                    return Ok(PartitionTransitionAnswer::Located(None));
                }
                let location = nervix_interconnect::PartitionKeyLocation {
                    origin: held.key.inherited_origin(),
                    standing: held.standing,
                };
                Ok(PartitionTransitionAnswer::Located(Some(location)))
            }
            PartitionTransitionRequest::CatalogShard { subject, after } => {
                // A partition that has read the whole catalog takes over none of its keys later. It
                // asks again, and nothing waits for that.
                if self.may_go_back_before(&subject) {
                    return Err(RemoteOperationFailure::not_ready(subject.operation()));
                }
                let Some(holdings) = self.holdings_for_claimant(&subject).await? else {
                    return Ok(PartitionTransitionAnswer::CatalogShard(
                        PartitionCatalogShard {
                            keys: Vec::new(),
                            next: None,
                        },
                    ));
                };
                let bytes = PartitionTransitionRequest::CLASS.payload_limit(self.executor());
                let page = super::branch_key::BranchKeyPageBudget::new(
                    bytes,
                    std::mem::size_of::<PartitionCatalogEntry>(),
                )
                .entries()
                .get();
                Ok(PartitionTransitionAnswer::CatalogShard(
                    self.partition_catalog_page(&holdings, subject.claimant, after, page),
                ))
            }
            PartitionTransitionRequest::Release { subject, key, time } => {
                self.answer_partition_release(&subject, key, time).await
            }
            PartitionTransitionRequest::Forget {
                subject,
                keys,
                confirmation,
            } => {
                self.answer_partition_forget(&subject, keys, confirmation)
                    .await
            }
            PartitionTransitionRequest::ClaimStatus {
                subject,
                fingerprint,
            } => {
                self.answer_partition_claim_status(&subject, fingerprint)
                    .await
            }
            PartitionTransitionRequest::Takeover { subject, key } => {
                let key = claimed_key(&subject, key)?;
                match (subject.entity.kind, key) {
                    (ModelKind::Parametrizer, Some(key)) => {
                        self.answer_key_takeover(&subject, &key).await
                    }
                    // Nobody asks it about another entity. The holding unit of a processor or a
                    // relay goes on with its own copy when a record needs it.
                    (_, _) => Err(RemoteOperationFailure::rejected(subject.operation())),
                }
            }
        }
    }

    /// Asks the claimant processor unit `subject.claimant` through its non-blocking read channel
    /// whether it holds or is claiming each key fingerprint.
    async fn answer_partition_claim_status(
        &self,
        subject: &PartitionClaimSubject,
        fingerprint: BranchKeyFingerprint,
    ) -> Result<PartitionTransitionAnswer, RemoteOperationFailure> {
        let reads = self.processor_unit(subject, subject.claimant, |task| task.reads.clone())?;
        let (response, answer) = oneshot::channel();
        if reads
            .send(
                super::processor_branch_task::ProcessorUnitRead::CheckTakenOver {
                    epoch: subject.epoch,
                    fingerprint,
                    response,
                },
            )
            .await
            .is_err()
        {
            return Err(RemoteOperationFailure::not_ready(subject.operation()));
        }
        let Ok(result) = answer.await else {
            return Err(RemoteOperationFailure::not_ready(subject.operation()));
        };
        Ok(PartitionTransitionAnswer::ClaimStatus(result?))
    }

    /// Hands the release of one key to the owner of the holding unit `subject` names: the partition
    /// of a parametrizer, the state task of a materialized relay's unit, or the supervisor of a
    /// processor's. Only a processor's branch holds work, so a partition's entry and a relay's row
    /// are released at once, whatever `time` says.
    async fn answer_partition_release(
        &self,
        subject: &PartitionClaimSubject,
        key: nervix_models::RemoteBranchKey,
        time: PartitionReleaseTime,
    ) -> Result<PartitionTransitionAnswer, RemoteOperationFailure> {
        let key = claimed_key(subject, key)?;
        let outcome = match subject.entity.kind {
            ModelKind::Parametrizer => {
                return self
                    .answer_parametrizer_partition_claim(subject, key, PartitionClaimStep::Release)
                    .await;
            }
            ModelKind::Relay => {
                let commands = self.materialized_holder(subject)?;
                self.release_materialized_row(&commands, subject, &key)
                    .await?
            }
            _ => {
                let holder = self.asked_processor(subject, subject.holder)?;
                holder
                    .ask(subject, key, |reply| HolderStep::Release { time, reply })
                    .await?
            }
        };
        Ok(PartitionTransitionAnswer::Claim(outcome))
    }

    /// Asks the owner of the holding unit `subject` names to forget every key of `keys`, and
    /// returns after the local save or after its assigned replicas save too, as requested.
    ///
    /// The unit forgets the keys in memory at once and hands back the wait for the store, which
    /// this request waits out by itself, so the unit's loop goes on meanwhile. A unit that ends
    /// first leaves the request unconfirmed, and the claimant asks again.
    async fn answer_partition_forget(
        &self,
        subject: &PartitionClaimSubject,
        keys: Vec<PartitionCatalogKey>,
        confirmation: PartitionForgetConfirmation,
    ) -> Result<PartitionTransitionAnswer, RemoteOperationFailure> {
        match subject.entity.kind {
            ModelKind::Parametrizer => {
                for named in keys {
                    nervix_primitives::task::consume_budget().await;
                    let key = claimed_key(subject, named.key)?;
                    // The partition stores its registry before it answers.
                    self.answer_parametrizer_partition_claim(
                        subject,
                        key,
                        PartitionClaimStep::Forget(confirmation),
                    )
                    .await?;
                }
            }
            ModelKind::Relay => {
                let holder_confirmation = if subject.holder == subject.claimant {
                    PartitionForgetConfirmation::Stored
                } else {
                    confirmation
                };
                let placement =
                    self.holder_state_placement(subject, RuntimeStateKind::MaterializedRelay)?;
                let commands = self.materialized_holder(subject)?;
                let stored = ask_holder(&commands, subject, |reply| {
                    RelayStateCommand::PartitionKey(RowHolderRequest {
                        epoch: subject.epoch,
                        claimant: subject.claimant,
                        step: RowHolderStep::Forget {
                            keys,
                            confirmation: holder_confirmation,
                            reply,
                        },
                    })
                })
                .await?;
                let revision = stored.revision();
                if !stored.reached().await {
                    return Err(RemoteOperationFailure::not_ready(subject.operation()));
                }
                if holder_confirmation == PartitionForgetConfirmation::Stored {
                    return Ok(PartitionTransitionAnswer::Forgotten);
                }
                let held = match placement {
                    Some(placement) => {
                        self.wait_for_holder_replicas(subject.operation(), placement, revision)
                            .await?
                    }
                    None => HeldBy::Nobody,
                };
                let (response, answered) = oneshot::channel();
                commands
                    .send(RelayStateCommand::ForgetReplicated {
                        epoch: subject.epoch,
                        revision,
                        held,
                        response,
                    })
                    .await
                    .map_err(|_| RemoteOperationFailure::not_ready(subject.operation()))?;
                if !matches!(answered.await, Ok(true)) {
                    return Err(RemoteOperationFailure::not_ready(subject.operation()));
                }
            }
            _ => {
                self.answer_processor_partition_forget(subject, keys, confirmation)
                    .await?;
            }
        }
        Ok(PartitionTransitionAnswer::Forgotten)
    }

    /// Removes processor branches from the holder. A claimant's own outdated branch must leave
    /// its local store before the newer branch can be installed, but waiting for its replica here
    /// would hold back that installation. The former holder instead confirms its saved removal on
    /// every assigned replica before it answers the claimant.
    async fn answer_processor_partition_forget(
        &self,
        subject: &PartitionClaimSubject,
        keys: Vec<PartitionCatalogKey>,
        confirmation: PartitionForgetConfirmation,
    ) -> Result<(), RemoteOperationFailure> {
        let placement = self.holder_state_placement(subject, RuntimeStateKind::BranchLru)?;
        let holder = self.asked_processor(subject, subject.holder)?;
        let holder_confirmation = if subject.holder == subject.claimant {
            PartitionForgetConfirmation::Stored
        } else {
            confirmation
        };
        let mut forgotten = Vec::with_capacity(keys.len());
        for named in keys {
            nervix_primitives::task::consume_budget().await;
            let key = claimed_key(subject, named.key)?;
            forgotten.push(
                holder
                    .ask(subject, key, |reply| HolderStep::Forget {
                        confirmation: holder_confirmation,
                        reply,
                    })
                    .await?,
            );
        }
        // The unit can end and begin anew between two keys. Each key's own save must finish.
        let mut revision: Option<u64> = None;
        for stored in forgotten {
            nervix_primitives::task::consume_budget().await;
            let waiting_for = stored.revision();
            if !stored.reached().await {
                return Err(RemoteOperationFailure::not_ready(subject.operation()));
            }
            revision = Some(match revision {
                Some(previous) => previous.max(waiting_for),
                None => waiting_for,
            });
        }
        let Some(revision) = revision else {
            return Ok(());
        };
        if subject.holder == subject.claimant || confirmation == PartitionForgetConfirmation::Stored
        {
            // The claimant's own outdated copy cannot wait for its replica before installing the
            // newer branch. An older input also needs only this save; the former holder remains
            // published until its replicas store the removal.
            return Ok(());
        }
        let held = match placement {
            Some(placement) => {
                self.wait_for_holder_replicas(subject.operation(), placement, revision)
                    .await?
            }
            None => HeldBy::Nobody,
        };
        let (response, answered) = oneshot::channel();
        holder
            .hand(ProcessorNodeCommand::PartitionForgetReplicated {
                epoch: subject.epoch,
                revision,
                held,
                response,
            })
            .await;
        if !matches!(answered.await, Ok(true)) {
            return Err(RemoteOperationFailure::not_ready(subject.operation()));
        }
        Ok(())
    }

    /// Places the saved state of the exact holder run this request addresses.
    fn holder_state_placement(
        &self,
        subject: &PartitionClaimSubject,
        kind: RuntimeStateKind,
    ) -> Result<Option<RuntimeStatePlacement>, RemoteOperationFailure> {
        if self.inner.state_store.is_none() {
            return Ok(None);
        }
        let placement = self
            .run_state_placement_for_unit(
                &subject.domain,
                kind,
                subject.entity.kind,
                subject.entity.identifier.clone(),
                subject.holder,
                None,
            )
            .map_err(|_| RemoteOperationFailure::not_ready(subject.operation()))?;
        Ok(Some(placement))
    }

    /// Wait until the holder's assigned replicas confirm a state without the forgotten keys.
    pub(super) async fn wait_for_holder_replicas(
        &self,
        subject: RemoteOperationSubject,
        placement: RuntimeStatePlacement,
        revision: u64,
    ) -> Result<HeldBy, RemoteOperationFailure> {
        if self.inner.state_store.is_none() {
            return Ok(HeldBy::Nobody);
        }
        let removed = TakenOver::within(placement, revision);
        let ended = CancellationToken::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            let held = self
                .until_replicas_hold(&removed, WhileMissing::Wait, &ended)
                .await
                .ok_or_else(|| RemoteOperationFailure::not_ready(subject.clone()))?;
            if self.is_still_held(&held) {
                return Ok(held);
            }
        }
    }

    /// `unit`, one of the two processor units that `subject` names, as the other one asks it for a
    /// step, while this node runs it.
    pub(super) fn asked_processor(
        &self,
        subject: &PartitionClaimSubject,
        unit: Unit,
    ) -> Result<AskedProcessor, RemoteOperationFailure> {
        self.processor_unit(subject, unit, |task| AskedProcessor {
            commands: task.commands.clone(),
            claim_turn: task.claim_turn.clone(),
        })
    }

    /// The commands of `unit`, one of the two processor units that `subject` names, while this node
    /// runs it.
    pub(super) fn processor_unit_commands(
        &self,
        subject: &PartitionClaimSubject,
        unit: Unit,
    ) -> Result<mpsc::Sender<ProcessorNodeCommand>, RemoteOperationFailure> {
        self.processor_unit(subject, unit, |task| task.commands.clone())
    }

    /// What `reach` takes from the task of `unit`, one of the two processor units that `subject`
    /// names, while this node runs it.
    fn processor_unit<T>(
        &self,
        subject: &PartitionClaimSubject,
        unit: Unit,
        reach: impl FnOnce(&ScheduledNodeTask) -> T,
    ) -> Result<T, RemoteOperationFailure> {
        let Some(execution) = self.inner.executions.get(&subject.domain) else {
            return Err(RemoteOperationFailure::unavailable(subject.operation()));
        };
        let unit = NodeUnitRef::new(subject.entity.clone(), unit);
        match execution.node_tasks.get(&unit) {
            Some(task) => Ok(reach(task)),
            None => Err(RemoteOperationFailure::not_ready(subject.operation())),
        }
    }

    /// The commands of the materialized relay unit that `subject` names as the holder.
    fn materialized_holder(
        &self,
        subject: &PartitionClaimSubject,
    ) -> Result<mpsc::Sender<RelayStateCommand>, RemoteOperationFailure> {
        self.materialized_unit_commands(subject, subject.holder)
    }

    /// The commands of `unit`, one of the two materialized relay units that `subject` names, while
    /// this node runs it.
    pub(super) fn materialized_unit_commands(
        &self,
        subject: &PartitionClaimSubject,
        unit: Unit,
    ) -> Result<mpsc::Sender<RelayStateCommand>, RemoteOperationFailure> {
        let Some(execution) = self.inner.executions.get(&subject.domain) else {
            return Err(RemoteOperationFailure::unavailable(subject.operation()));
        };
        let unit = RelayUnitRef::new(RelayName::from(&subject.entity.identifier), unit);
        match execution.relay_state_tasks.get(&unit) {
            Some(task) => Ok(task.commands.clone()),
            None => Err(RemoteOperationFailure::not_ready(subject.operation())),
        }
    }
}

/// Where a holding unit answers one step a claimant asked of it, or refuses it.
pub(super) struct HolderReply<T>(oneshot::Sender<Result<T, RemoteOperationFailure>>);

impl<T> HolderReply<T> {
    /// A reply, and where its answer arrives.
    pub(super) fn channel() -> (Self, oneshot::Receiver<Result<T, RemoteOperationFailure>>) {
        let (answered, answer) = oneshot::channel();
        (Self(answered), answer)
    }

    /// Answers the claimant, unless it no longer waits.
    pub(super) fn answer(self, answer: Result<T, RemoteOperationFailure>) {
        self.0.send(answer).means_peer_left("partition claimant");
    }
}

/// Asks the holding unit that takes `commands` for one step, in the command `ask` builds around the
/// unit's reply, and waits for its answer. A unit that ends without one was not ready for the step.
pub(super) async fn ask_holder<C, T>(
    commands: &mpsc::Sender<C>,
    subject: &PartitionClaimSubject,
    ask: impl FnOnce(HolderReply<T>) -> C,
) -> Result<T, RemoteOperationFailure> {
    let (reply, answer) = HolderReply::channel();
    commands
        .send(ask(reply))
        .await
        .means_shutdown("unit asked for a claim step");
    holder_answer(answer, subject).await
}

/// Waits for the `answer` a holding unit owes for a step. A unit that ended drops the step with its
/// command, taken or not, and was not ready for it.
async fn holder_answer<T>(
    answer: oneshot::Receiver<Result<T, RemoteOperationFailure>>,
    subject: &PartitionClaimSubject,
) -> Result<T, RemoteOperationFailure> {
    match answer.await {
        Ok(answer) => answer,
        Err(_) => Err(RemoteOperationFailure::not_ready(subject.operation())),
    }
}

/// Where the units that move keys with one processor unit take turns for a place among its commands:
/// the claimants of the keys it holds, and the holders that wait for it to take a key over.
///
/// A unit takes one command at a time, in the order they came, and any number of units can ask it
/// for a step at once. Were they all to wait among its commands, a checkpoint, or the report of a
/// claim of the unit's own, would wait behind every one of them. So only the one whose turn it is
/// waits there. Of the steps the unit has yet to take, another command then waits for two at most:
/// the one the channel holds, and the one whose turn it is.
#[derive(Clone, Default)]
pub(super) struct ClaimStepTurn(Arc<Mutex<()>>);

/// A processor unit, as the units that move keys with it ask it for their steps.
pub(super) struct AskedProcessor {
    commands: mpsc::Sender<ProcessorNodeCommand>,
    claim_turn: ClaimStepTurn,
}

impl AskedProcessor {
    /// Waits for the turn, and then until the unit's channel holds `step`. What the unit then does
    /// about it keeps nobody else from asking.
    pub(super) async fn hand(&self, step: ProcessorNodeCommand) {
        let _turn = self.claim_turn.0.lock().await;
        self.commands
            .send(step)
            .await
            .means_shutdown("processor unit asked for a claim step");
    }

    /// Asks the unit for the step on `key` that `step` builds around the unit's reply, and waits for
    /// its answer.
    async fn ask<T>(
        &self,
        subject: &PartitionClaimSubject,
        key: Option<BranchKey>,
        step: impl FnOnce(HolderReply<T>) -> HolderStep,
    ) -> Result<T, RemoteOperationFailure> {
        let (reply, answer) = HolderReply::channel();
        let request = HolderKeyRequest {
            epoch: subject.epoch,
            claimant: subject.claimant,
            key,
            step: step(reply),
        };
        self.hand(ProcessorNodeCommand::PartitionKey(request)).await;
        holder_answer(answer, subject).await
    }
}

/// Decides whether a holding unit takes a forget, which a planned move of the unit rules out.
///
/// The move freezes the unit and captures its state, and the unit's next owner starts from that. A
/// key the unit forgets after the capture comes back there, and its claimant, once told that the
/// key is gone, never asks for it again.
pub(super) struct ForgetAdmission {
    freeze: OwnershipHandoffFreezeWatch,
    /// The unit's work, which a move waits for before it captures the state.
    work: Arc<NodeQuiesceCounters>,
    /// Whether a freeze refused a forget whose claimant has not been told since that the unit
    /// takes forgets again.
    refused: bool,
}

impl ForgetAdmission {
    /// The admission of the forgets that `unit` is asked for on `runtime`'s node.
    pub(super) fn of(runtime: &Runtime, unit: DomainNodeUnitRef) -> Self {
        let member = NodeUnitRef::new(unit.entity.node.clone(), unit.unit);
        let work = runtime.unit_quiesce_counters(&unit.entity.domain, member);
        Self {
            freeze: OwnershipHandoffFreezeWatch::for_unit(runtime, unit),
            work,
            refused: false,
        }
    }

    /// Counts a forget as work of the unit while the unit drops the keys, so a move captures its
    /// state only once they are gone. Absent while the unit is frozen: the forget is refused as not
    /// ready, and the claimant asks whichever node owns the unit once the move is over.
    pub(super) fn begin(&mut self) -> Option<NodeQuiesceWorkGuard> {
        let work = self.freeze.begin_own_work(&self.work);
        if work.is_none() {
            self.refused = true;
        }
        work
    }

    /// Whether the unit, which its loop found `frozen` or not, takes the forgets again that a freeze
    /// refused, reported once per such freeze. A refused claimant waits for the unit's next
    /// publication, and a move that is given up changes nothing the unit would publish by itself.
    pub(super) fn reopened(&mut self, frozen: bool) -> bool {
        if frozen {
            return false;
        }
        std::mem::take(&mut self.refused)
    }
}

/// The key that one of the two units `subject` names tells the other.
pub(super) fn claimed_key(
    subject: &PartitionClaimSubject,
    key: nervix_models::RemoteBranchKey,
) -> Result<Option<BranchKey>, RemoteOperationFailure> {
    BranchKey::from_remote_key(key)
        .map_err(|error| RemoteOperationFailure::failed(subject.operation(), format!("{error:#}")))
}

/// The question a claimant's node asks the owner of a holding unit whose part of a partition
/// transition a claim step waits for: what the unit publishes about it there.
pub(in crate::runtime) struct PartitionHoldingsQuestion;

impl RemoteUnitQuestion for PartitionHoldingsQuestion {
    type Answer = UnitHoldingsRevision;
    type Named = DomainNodeUnitRef;
    type Request = PartitionHoldingsAwaitedRequest;

    const ABOUT: &'static str = "the holdings of partition transition units";

    fn request(units: Vec<(Self::Named, Option<Self::Answer>)>) -> Self::Request {
        PartitionHoldingsAwaitedRequest {
            units: units
                .into_iter()
                .map(|(unit, known)| AwaitedUnitHoldings {
                    domain: unit.entity.domain,
                    entity: unit.entity.node,
                    unit: unit.unit,
                    known,
                })
                .collect(),
        }
    }

    fn changed(
        response: PartitionHoldingsAwaitedResponse,
    ) -> Vec<(DomainNodeUnitRef, Self::Answer)> {
        response
            .changed
            .into_iter()
            .map(|change| {
                (
                    DomainNodeUnitRef::new(change.entity.in_domain(&change.domain), change.unit),
                    change.holdings,
                )
            })
            .collect()
    }

    fn watches(runtime: &Runtime) -> &RemoteUnitWatches<Self> {
        &runtime.inner.partition_holdings_watches
    }
}

impl Runtime {
    /// Answers another node's `partition_holdings_awaited` request: once what one of its units
    /// publishes here differs from what it names, at once when it does now.
    ///
    /// A node that saves what it holds to stop goes on answering. Its save waits for input that a
    /// unit on the asking node can hold up until that unit hears of the change. A request answered
    /// once every unit here has ended names no unit, so the asking node asks this node's next run
    /// instead, and no question that is still open holds up the end of this one.
    pub(crate) async fn partition_holdings_changed(
        &self,
        request: PartitionHoldingsAwaitedRequest,
    ) -> PartitionHoldingsAwaitedResponse {
        let registry = &self.inner.partition_holdings;
        let mut changes = registry.subscribe();
        let mut stop_steps = self.stop_steps();
        loop {
            nervix_primitives::task::consume_budget().await;
            // Marked seen before the units are read, so a change after the read wakes the wait.
            changes.mark_unchanged();
            if stop_steps.borrow_and_update().every_unit_has_ended() {
                return PartitionHoldingsAwaitedResponse {
                    changed: Vec::new(),
                };
            }
            let changed = request
                .units
                .iter()
                .filter_map(|awaited| {
                    let unit = DomainNodeUnitRef::new(
                        awaited.entity.clone().in_domain(&awaited.domain),
                        awaited.unit,
                    );
                    let holdings = registry.revision_of(&unit);
                    (awaited.known != Some(holdings)).then(|| ChangedUnitHoldings {
                        domain: awaited.domain.clone(),
                        entity: awaited.entity.clone(),
                        unit: awaited.unit,
                        holdings,
                    })
                })
                .collect::<Vec<_>>();
            if !changed.is_empty() {
                return PartitionHoldingsAwaitedResponse { changed };
            }
            nervix_primitives::select! {
                biased;
                change = changes.changed() => change.verified(
                    "the waiting question borrows the registry, which keeps the sender it \
                     subscribed to",
                ),
                step = stop_steps.changed() => step.verified(
                    "the waiting question borrows the runtime, which keeps the sender it \
                     subscribed to",
                ),
            }
        }
    }
}

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
mod tests {
    use std::collections::BTreeMap;

    use futures_util::FutureExt as _;
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_interconnect::{
        AwaitedUnitHoldings, PartitionClaimOutcome, PartitionClaimSubject,
        PartitionHoldingsAwaitedRequest, PartitionReleaseTime, UnitHoldingsRevision,
    };
    use nervix_models::{
        CheckpointLineage, ClusterSchedule, DomainName, DomainNodeRef, DomainNodeUnitRef,
        FieldName, InheritedCopyStanding, ModelKind, ModelName, NodeRef, ParametrizerName,
        PartitionEpochNumber, Unit,
    };
    use nervix_primitives::sync::mpsc;
    use nervix_recovery::NoReceiver as _;

    use super::{
        AskedProcessor, BranchKey, ClaimStepTurn, GivenKey, HolderStart, HolderStep,
        HoldingsTracker, KeyPartitionTarget, MisplacedKeys, PartitionCatalogStatus,
        PartitionHoldingsRegistry, ProcessorNodeCommand, Runtime, UnitHoldings,
        UnitHoldingsPublication,
    };
    use crate::{
        registry::PlannedClusterRevision,
        runtime::{
            DomainsElsewhere,
            relay_interaction::RELAY_INTERACTION_COMMAND_CAPACITY,
            test_fixtures::{named, scheduled_single_partition},
        },
        runtime_schema::RuntimeValue,
    };

    fn branch_key(name: &str) -> BranchKey {
        BranchKey::from_fields([(
            FieldName::parse("branch").assured("the test field name is valid"),
            RuntimeValue::String(name.to_owned()),
        )])
        .assured("one field forms a branch key")
    }

    /// The unit that holds a key outside its partition, as another node names it.
    fn holding_unit() -> DomainNodeUnitRef {
        DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                DomainName::parse("payments").assured("the test domain name is valid"),
                ModelKind::Deduplicator,
                ModelName::parse("distinct_events").assured("the test entity name is valid"),
            ),
            Unit::partition(1),
        )
    }

    /// Publishes that [`holding_unit`] takes part in a change on the node of `runtime`.
    fn publish_holding_unit(runtime: &Runtime) -> UnitHoldingsPublication {
        UnitHoldingsPublication::register(
            runtime,
            holding_unit(),
            UnitHoldings {
                parametrizer: ParametrizerName::parse("by_tenant")
                    .assured("the test parametrizer name is valid"),
                epoch: PartitionEpochNumber::FIRST.next(),
                start: HolderStart {
                    lineage: CheckpointLineage::new(1),
                    sequence: 0,
                },
                misplaced: MisplacedKeys::new(),
                claimed: 0,
                claiming: 1,
                waiting: 0,
                revision: 0,
            },
        )
    }

    /// A later inherited partition change may bring several destinations forward while a
    /// different key's removal still waits for replicas. One publication must show those new
    /// destinations and count the forgotten key until its removal is replicated, without making
    /// the removed copy claimable again.
    #[test]
    fn a_pending_forget_does_not_hide_destinations_of_continuing_claims() {
        let runtime = Runtime::new();
        let publication = publish_holding_unit(&runtime);
        let mut tracker = HoldingsTracker {
            parametrizer: named("by_tenant"),
            epoch: PartitionEpochNumber::FIRST.next(),
            start: HolderStart {
                lineage: CheckpointLineage::new(1),
                sequence: 0,
            },
            misplaced: MisplacedKeys::new(),
            unreplicated: None,
            claimed: 0,
            publication,
        };
        let forgotten = branch_key("forgotten");
        let first = branch_key("first");
        let second = branch_key("second");
        for key in [&forgotten, &first, &second] {
            tracker.hold_unplaced(key, InheritedCopyStanding::Begun);
        }
        tracker.publish(0, 0);
        tracker.leave_once_replicated(12, [forgotten.fingerprint()], |_| false);

        let given_first = GivenKey {
            claimant: Unit::partition(2),
            asked_for: None,
        };
        let given_second = GivenKey {
            claimant: Unit::partition(3),
            asked_for: None,
        };
        assert!(tracker.gave(&first, given_first));
        assert!(tracker.gave(&second, given_second));
        tracker.publish_keys(&[first.clone(), second.clone()], 0, 0);

        let published = tracker.publication.misplaced();
        assert!(published.contains_key(&forgotten.fingerprint()));
        assert!(runtime.inner.partition_holdings.misplaces(
            &holding_unit(),
            tracker.epoch,
            &forgotten.fingerprint(),
        ));
        tracker.observe_stored(12);
        assert!(!runtime.inner.partition_holdings.misplaces(
            &holding_unit(),
            tracker.epoch,
            &forgotten.fingerprint(),
        ));
        assert_eq!(
            tracker.publication.published.load().counts().held,
            3,
            "a replica may still restore the forgotten key"
        );
        assert!(!tracker.may_offer_removals(false));
        tracker.allow_removal_offer(std::iter::once(forgotten.fingerprint()));
        assert!(tracker.may_offer_removals(false));
        assert_eq!(
            published.get(&first.fingerprint()).map(|key| key.target),
            Some(KeyPartitionTarget::Given(given_first))
        );
        assert_eq!(
            published.get(&second.fingerprint()).map(|key| key.target),
            Some(KeyPartitionTarget::Given(given_second))
        );
        assert!(tracker.observe_replicated(12));
        tracker.publish(0, 0);
        assert!(
            !tracker
                .publication
                .misplaced()
                .contains_key(&forgotten.fingerprint())
        );
    }

    /// A claimant restored after a handoff must find a former holder whose local save already
    /// removed the key, so it can finish the replica-confirmed forget that the old owner began.
    #[test]
    fn a_catalog_still_names_a_key_waiting_for_its_holders_replicas() {
        let runtime = Runtime::new();
        let publication = publish_holding_unit(&runtime);
        let mut tracker = HoldingsTracker {
            parametrizer: named("by_tenant"),
            epoch: PartitionEpochNumber::FIRST.next(),
            start: HolderStart {
                lineage: CheckpointLineage::new(1),
                sequence: 0,
            },
            misplaced: MisplacedKeys::new(),
            unreplicated: None,
            claimed: 0,
            publication,
        };
        let key = branch_key("claimed");
        let claimant = Unit::partition(2);
        tracker.hold_unplaced(&key, InheritedCopyStanding::Begun);
        assert!(tracker.gave(
            &key,
            GivenKey {
                claimant,
                asked_for: None,
            },
        ));
        tracker.publish_keys(std::slice::from_ref(&key), 0, 0);
        tracker.leave_once_replicated(12, [key.fingerprint()], |_| false);
        tracker.observe_stored(12);

        let published = tracker.publication.published.load();
        let catalog = runtime.partition_catalog_page(&published, claimant, None, 10);
        assert_eq!(catalog.keys.len(), 1);
        assert_eq!(catalog.keys[0].key.fingerprint, key.fingerprint());
        assert_eq!(
            catalog.keys[0].status,
            PartitionCatalogStatus::AwaitingReplicaRemoval,
        );
        assert!(!runtime.inner.partition_holdings.misplaces(
            &holding_unit(),
            tracker.epoch,
            &key.fingerprint(),
        ));
    }

    /// Ending another key while a forget waits for replicas removes that key from the published
    /// holdings immediately, without making the forgotten key disappear before replication.
    #[test]
    fn an_ordinary_removal_is_withdrawn_during_a_pending_forget() {
        let runtime = Runtime::new();
        let publication = publish_holding_unit(&runtime);
        let mut tracker = HoldingsTracker {
            parametrizer: named("by_tenant"),
            epoch: PartitionEpochNumber::FIRST.next(),
            start: HolderStart {
                lineage: CheckpointLineage::new(1),
                sequence: 0,
            },
            misplaced: MisplacedKeys::new(),
            unreplicated: None,
            claimed: 0,
            publication,
        };
        let forgotten = branch_key("forgotten");
        let ordinary = branch_key("ordinary");
        tracker.hold_unplaced(&forgotten, InheritedCopyStanding::Begun);
        tracker.hold_unplaced(&ordinary, InheritedCopyStanding::Begun);
        tracker.publish(0, 0);
        tracker.leave_once_replicated(12, [forgotten.fingerprint()], |key| key != &forgotten);

        if tracker.withdraw(std::slice::from_ref(&ordinary)) {
            tracker.publish(0, 0);
        }
        let published = tracker.publication.misplaced();
        assert!(published.contains_key(&forgotten.fingerprint()));
        assert!(!published.contains_key(&ordinary.fingerprint()));
    }

    /// A branch can end for good and its unit look for such branches only later. A key forgotten
    /// in between is told to the replicas on its own terms: nobody may ever ask the unit to forget
    /// the other key, and waiting for that would keep the forgotten one from the replicas as well.
    /// The key that ended leaves with the unit's next look.
    #[test]
    fn a_branch_that_ended_for_good_holds_no_forgotten_key_back_from_the_replicas() {
        let runtime = Runtime::new();
        let publication = publish_holding_unit(&runtime);
        let mut tracker = HoldingsTracker {
            parametrizer: named("by_tenant"),
            epoch: PartitionEpochNumber::FIRST.next(),
            start: HolderStart {
                lineage: CheckpointLineage::new(1),
                sequence: 0,
            },
            misplaced: MisplacedKeys::new(),
            unreplicated: None,
            claimed: 0,
            publication,
        };
        let [forgotten, ended, held] = ["forgotten", "ended", "held"].map(branch_key);
        for key in [&forgotten, &ended, &held] {
            tracker.hold_unplaced(key, InheritedCopyStanding::Begun);
        }
        tracker.publish(0, 0);
        tracker.leave_once_replicated(12, [forgotten.fingerprint()], |key| key == &held);
        assert!(
            !tracker.may_offer_removals(true),
            "the forgotten key's claimant may have no replica with it yet"
        );
        tracker.allow_removal_offer([forgotten.fingerprint()]);
        assert!(tracker.may_offer_removals(true));

        // A forget can name a key that the unit goes on with. That one stays as it is.
        tracker.leave_once_replicated(13, [held.fingerprint()], |key| key == &held);
        assert!(tracker.may_offer_removals(true));

        assert!(!tracker.retain(|key| key == &held));
        let published = tracker.publication.misplaced();
        assert!(!published.contains_key(&ended.fingerprint()));
        for key in [&forgotten, &held] {
            assert!(published.contains_key(&key.fingerprint()));
        }
        assert!(tracker.observe_replicated(12));
        tracker.publish(0, 0);
        assert_eq!(tracker.publication.published.load().counts().held, 1);
    }

    /// What another node asks that knows that [`holding_unit`] publishes nothing, and waits until
    /// that changes.
    fn await_holding_unit() -> PartitionHoldingsAwaitedRequest {
        let unit = holding_unit();
        PartitionHoldingsAwaitedRequest {
            units: vec![AwaitedUnitHoldings {
                domain: unit.entity.domain,
                entity: unit.entity.node,
                unit: unit.unit,
                known: Some(UnitHoldingsRevision::Unpublished),
            }],
        }
    }

    /// Any number of claimants can ask a unit for a step at once, and a command that comes after all
    /// of them is taken third at the latest. Every claimant still gets its answer.
    #[nervix_primitives::test]
    async fn a_command_goes_before_all_but_two_of_the_claimants_that_ask_the_unit_for_a_step() {
        const CLAIMANTS: usize = 8;
        let (commands, mut unit) = mpsc::channel(RELAY_INTERACTION_COMMAND_CAPACITY);
        let holder = AskedProcessor {
            commands: commands.clone(),
            claim_turn: ClaimStepTurn::default(),
        };
        let subject = PartitionClaimSubject {
            domain: named("payments"),
            entity: NodeRef::new(
                ModelKind::Deduplicator,
                named::<ModelName>("distinct_events"),
            ),
            epoch: PartitionEpochNumber::FIRST.next(),
            holder: Unit::SINGLE,
            claimant: Unit::partition(1),
        };

        let mut claimants = Vec::with_capacity(CLAIMANTS);
        for _ in 0..CLAIMANTS {
            let mut claimant = Box::pin(holder.ask(&subject, None, |reply| HolderStep::Release {
                time: PartitionReleaseTime::WorkFinished,
                reply,
            }));
            assert!(futures_util::poll!(claimant.as_mut()).is_pending());
            claimants.push(claimant);
        }
        let mut retiring =
            Box::pin(commands.send(ProcessorNodeCommand::PartitionTransitionRetired));
        assert!(futures_util::poll!(retiring.as_mut()).is_pending());

        let taking = async {
            let mut steps_before_command = None;
            let mut steps = 0_usize;
            while steps < CLAIMANTS || steps_before_command.is_none() {
                nervix_primitives::task::consume_budget().await;
                match unit
                    .recv()
                    .await
                    .assured("the test holds a sender of the unit's commands")
                {
                    ProcessorNodeCommand::PartitionKey(request) => {
                        let HolderStep::Release { reply, .. } = request.step else {
                            panic!("the claimants only ask for a release");
                        };
                        reply.answer(Ok(PartitionClaimOutcome::NotHeld));
                        steps = steps
                            .checked_add(1)
                            .assured("each of a few claimants asks for one step");
                    }
                    ProcessorNodeCommand::PartitionTransitionRetired => {
                        steps_before_command = Some(steps);
                    }
                    _ => panic!("the test sends the unit no other command"),
                }
            }
            steps_before_command
        };
        let (answers, retired, steps_before_command) =
            futures_util::join!(futures_util::future::join_all(claimants), retiring, taking);
        retired.means_shutdown("the unit of the test");
        for answer in answers {
            let outcome = answer.expect("the unit answers every claimant");
            assert_eq!(outcome, PartitionClaimOutcome::NotHeld);
        }
        assert_eq!(steps_before_command, Some(2));
    }

    /// A parametrizer partition's owner in transition keeps its unit's holdings publication in the
    /// node's own state, so the publication must not keep that state alive: the node's runtime, and
    /// the database it holds, end with the node's last handle, as a crashed node's do.
    #[test]
    fn a_holdings_publication_does_not_keep_its_node_state_alive() {
        let runtime = Runtime::new();
        let state = runtime.downgrade();
        let publication = publish_holding_unit(&runtime);
        drop(runtime);
        assert!(
            state.upgrade().is_none(),
            "a unit's holdings publication kept its node's runtime alive"
        );
        // Ending after its node's state, the publication finds nothing left to withdraw.
        drop(publication);
    }

    /// A claim on another node can wait for what a unit here publishes, while the save of this
    /// node waits for input that this claim holds up. So a node that saves what it holds goes on
    /// telling what its units publish.
    #[nervix_primitives::test]
    async fn a_node_that_saves_what_it_holds_still_tells_what_its_units_publish() {
        let runtime = Runtime::default();
        runtime.mark_node_saving(DomainsElsewhere::NONE);
        let mut waiting = std::pin::pin!(runtime.partition_holdings_changed(await_holding_unit()));
        assert!(
            waiting.as_mut().now_or_never().is_none(),
            "the unit published nothing yet"
        );

        let _publication = publish_holding_unit(&runtime);
        let answer = waiting
            .now_or_never()
            .expect("the change answers the question at once");
        let [change] = answer.changed.as_slice() else {
            panic!("the answer names the one unit that changed, found {answer:?}");
        };
        assert_eq!(change.unit, holding_unit().unit);
        assert_ne!(change.holdings, UnitHoldingsRevision::Unpublished);
    }

    /// Nothing a question waits for happens on a node whose units have all ended. The question then
    /// ends without naming a unit, so the node closes its connections without waiting for it.
    #[nervix_primitives::test]
    async fn a_question_about_a_units_holdings_ends_with_the_units_of_the_node_it_asks() {
        let runtime = Runtime::default();
        let mut waiting = std::pin::pin!(runtime.partition_holdings_changed(await_holding_unit()));
        assert!(
            waiting.as_mut().now_or_never().is_none(),
            "the unit published nothing yet"
        );

        runtime.shutdown().await;
        let answer = waiting
            .now_or_never()
            .expect("the end of the node's units ends the question at once");
        assert!(
            answer.changed.is_empty(),
            "an ended unit tells nothing new, found {answer:?}"
        );
    }

    /// A node learns that another one owns its unit before it stops its own run of it. A part the
    /// run takes up in between is older than every part of the unit's next owner.
    #[test]
    fn a_unit_its_node_lost_takes_up_its_part_in_its_own_history() {
        const OWNED: CheckpointLineage = CheckpointLineage::new(10);
        const LOST: CheckpointLineage = CheckpointLineage::new(11);
        const RETURNED: CheckpointLineage = CheckpointLineage::new(12);
        let runtime = Runtime::new();
        let domain: DomainName = named("payments");
        let unit = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                domain.clone(),
                ModelKind::Parametrizer,
                named::<ModelName>("by_tenant"),
            ),
            Unit::SINGLE,
        );
        let learn_owner = |owner: &str, history: CheckpointLineage| {
            let schedule = PlannedClusterRevision::of(&ClusterSchedule::from_iter([
                scheduled_single_partition(&domain, owner),
            ]))
            .expect("the schedule of the parametrizer is complete");
            runtime.install_checkpoint_lineages(
                &BTreeMap::from([(unit.clone(), history)]),
                &schedule,
                &named("node-1"),
            );
        };

        learn_owner("node-1", OWNED);
        let first = runtime.next_holder_start(&unit);
        assert_eq!(first.lineage, OWNED);

        learn_owner("node-2", LOST);
        let after_the_loss = runtime.next_holder_start(&unit);
        assert_eq!(after_the_loss.lineage, OWNED);
        assert!(first < after_the_loss);
        let next_owner = HolderStart {
            lineage: LOST,
            sequence: 0,
        };
        assert!(after_the_loss < next_owner);

        learn_owner("node-1", RETURNED);
        let returned = runtime.next_holder_start(&unit);
        assert_eq!(returned.lineage, RETURNED);
        assert!(next_owner < returned);
    }

    /// Units of processors and materialized relays begin their holdings through `HoldingsTracker`:
    /// keys whose stored inherited origin already proves they belong to this unit in the current
    /// epoch are not published as misplaced after a restart, planned move, or failover, whereas
    /// earlier-epoch keys and keys with another unit's origin remain misplaced. Restored given
    /// entries appear with `KeyPartitionTarget::Given` from the initial publication.
    #[test]
    fn holdings_tracker_skips_inherited_keys_settled_in_the_current_epoch() {
        use std::{collections::BTreeSet, num::NonZeroU16};

        use nervix_models::{
            ExternalPartition, FieldName, InheritedPartitionOrigin, PartitionEpochNumber,
            ResolvedParametrizerPartitions,
        };

        use super::{
            super::{
                BranchKey, RelayPartitioning,
                partition_claims::{GivenKey, KeyPartitionTarget, UnitPartitionTransition},
            },
            HoldingsTracker,
        };
        use crate::runtime_schema::RuntimeValue;

        let runtime = Runtime::new();
        let domain: DomainName = named("orders");
        let unit = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                domain.clone(),
                ModelKind::Deduplicator,
                named::<ModelName>("grown_dedup"),
            ),
            Unit::partition(5),
        );
        let previous_epoch = PartitionEpochNumber::FIRST;
        let current_epoch = previous_epoch.next();
        let transition = UnitPartitionTransition {
            parametrizer: named("by_customer"),
            epoch: current_epoch,
            current: RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Inherited(
                NonZeroU16::new(8).expect("nonzero"),
            )),
            previous: RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Inherited(
                NonZeroU16::new(4).expect("nonzero"),
            )),
            holding: BTreeSet::new(),
            unit: Unit::partition(5),
        };
        let key_with_origin = |name: &str, epoch: PartitionEpochNumber, shard: u32| {
            BranchKey::from_inherited_fields(
                [(
                    FieldName::parse("customer").expect("literal field name"),
                    RuntimeValue::String(name.to_string()),
                )],
                InheritedPartitionOrigin {
                    partition: ExternalPartition::new(shard),
                    epoch,
                    unit: Unit::partition(shard),
                },
            )
            .expect("a literal inherited branch key builds")
        };
        let settled_here = key_with_origin("acme", current_epoch, 5);
        let from_previous_epoch = key_with_origin("beta", previous_epoch, 1);
        let settled_elsewhere = key_with_origin("gamma", current_epoch, 6);
        let given_origin = InheritedPartitionOrigin {
            partition: ExternalPartition::new(7),
            epoch: current_epoch,
            unit: Unit::partition(7),
        };
        let given = GivenKey {
            claimant: Unit::partition(7),
            asked_for: Some(given_origin),
        };

        let tracker = HoldingsTracker::begin_with_given(
            &runtime,
            unit,
            &transition,
            [
                (Some(settled_here.clone()), InheritedCopyStanding::Retained),
                (
                    Some(from_previous_epoch.clone()),
                    InheritedCopyStanding::Retained,
                ),
                (
                    Some(settled_elsewhere.clone()),
                    InheritedCopyStanding::Retained,
                ),
            ],
            [(from_previous_epoch.clone(), given)],
        );

        assert!(
            !tracker.needs_confirmation(&Some(settled_here.clone())),
            "a key settled in the current epoch is not misplaced after restart"
        );
        assert_eq!(tracker.target_of(&settled_here), None);
        assert!(
            tracker.needs_confirmation(&Some(from_previous_epoch.clone())),
            "an earlier-epoch key remains misplaced"
        );
        assert_eq!(
            tracker.target_of(&from_previous_epoch),
            Some(KeyPartitionTarget::Given(given)),
            "a restored given key publishes its claimant immediately"
        );
        assert!(
            tracker.needs_confirmation(&Some(settled_elsewhere.clone())),
            "a key whose current-epoch origin names another unit remains misplaced"
        );
        assert_eq!(
            tracker.target_of(&settled_elsewhere),
            Some(KeyPartitionTarget::Unknown)
        );
    }

    #[test]
    fn holdings_in_returns_units_in_canonical_order() {
        let domain: DomainName = named("orders");
        let parametrizer: ParametrizerName = named("by_tenant");
        let epoch = PartitionEpochNumber::FIRST.next();
        let make_unit = |entity: &str, partition: u32| {
            DomainNodeUnitRef::new(
                DomainNodeRef::node_in(
                    domain.clone(),
                    ModelKind::Deduplicator,
                    named::<ModelName>(entity),
                ),
                Unit::partition(partition),
            )
        };
        let inserted = [
            make_unit("dedupe_b", 3),
            make_unit("dedupe_a", 7),
            make_unit("dedupe_b", 0),
            make_unit("dedupe_a", 2),
            make_unit("dedupe_a", 0),
            make_unit("dedupe_b", 5),
        ];
        let mut expected = inserted
            .iter()
            .map(|unit| (unit.entity.node.clone(), unit.unit))
            .collect::<Vec<_>>();
        expected.sort();

        for _ in 0..16 {
            let holdings = PartitionHoldingsRegistry::default();
            for unit in &inserted {
                holdings.register(
                    unit.clone(),
                    UnitHoldings {
                        parametrizer: parametrizer.clone(),
                        epoch,
                        start: HolderStart {
                            lineage: CheckpointLineage::new(1),
                            sequence: 1,
                        },
                        misplaced: MisplacedKeys::new(),
                        claimed: 0,
                        claiming: 0,
                        waiting: 0,
                        revision: 0,
                    },
                );
            }
            let actual = holdings
                .holdings_in(&domain, &parametrizer, epoch)
                .into_iter()
                .map(|entry| (entry.entity, entry.unit))
                .collect::<Vec<_>>();
            assert_eq!(actual, expected);
        }
    }
}
