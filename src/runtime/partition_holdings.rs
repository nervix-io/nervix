//! The keys each unit of a branch-keyed entity holds outside their partition while its
//! parametrizer's partition count changes, as the unit's owner publishes them for claimants and
//! observers.
//!
//! Layer: data plane.
//!
//! - **Owns.** Each local unit's published holdings in its parametrizer's current epoch (every key
//!   it holds that the current count places in another unit, with that unit, and each one it gave
//!   away until its node has stored that; the keys it claimed; the claims it has in flight), the
//!   registry claimants and observers read them through, the announcement of every change to it,
//!   the catalog pages and holdings answers built from them, the wait of a leader's question until
//!   the units it names settle, the way a claimant's release or forget takes to the unit that
//!   holds the key and back, the turn such steps take for a place among a processor unit's
//!   commands, and whether a holder takes a forget while a planned move may have captured its
//!   state.
//! - **Depends on.** Branch-key fingerprints, units, epochs, the interconnect answer shapes, the
//!   commands of the holding units, their counted work and their ownership freeze, and the wait
//!   for a stored revision of their state.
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
                  key's first input parks or its parked input is released; no record path reaches \
                  this registry"
    )
)]

use imbl::{GenericOrdMap, shared_ptr::DefaultSharedPtr};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::{
    AwaitedUnitHoldings, ChangedUnitHoldings, PartitionCatalogKey, PartitionCatalogShard,
    PartitionClaimSubject, PartitionHoldingsAwaitedRequest, PartitionHoldingsAwaitedResponse,
    PartitionReleaseTime, PartitionTransitionAnswer, PartitionTransitionDrainStatus,
    PartitionTransitionRequest, RemoteOperationFailure, RemoteOperationSubject,
    UnitHoldingsRevision, UnitPartitionHoldings,
};
use nervix_models::{
    BranchKeyFingerprint, DomainName, DomainNodeUnitRef, HolderStart, ModelKind, NodeUnitRef,
    ParametrizerName, PartitionEpochNumber, RelayName, Unit, UnitPartitionCounts,
};
use nervix_primitives::{
    collections::DashMap,
    publication::ArcSwap,
    sync::{
        Arc, Mutex, StdArc,
        atomic::{AtomicU64, Ordering},
        mpsc, oneshot, watch,
    },
};
use nervix_recovery::NoReceiver as _;
use tracing::debug;

use super::{
    BranchKey, NodeQuiesceCounters, NodeQuiesceWorkGuard, OwnershipHandoffFreezeWatch,
    ProcessorNodeCommand, RelayUnitRef, Runtime, ScheduledNodeTask, WeakRuntime,
    local_save::NodeSave,
    materialized_partition_moves::{RelayStateCommand, RowHolderRequest, RowHolderStep},
    parametrizer_partition::PartitionClaimStep,
    partition_claims::{KeyPartitionTarget, UnitPartitionTransition},
    processor_partition_moves::{HolderKeyRequest, HolderStep},
    remote_unit_watch::{RemoteUnitQuestion, RemoteUnitWatches},
};

#[cfg(all(test, feature = "shuttle"))]
#[path = "partition_holdings_shuttle_tests.rs"]
mod shuttle_tests;

/// The keys one unit holds outside their partition, in fingerprint order. Persistent, so a
/// publication shares it rather than copying it.
pub(super) type MisplacedKeys = GenericOrdMap<BranchKeyFingerprint, MisplacedKey, DefaultSharedPtr>;

/// One key a unit holds outside its partition.
#[derive(Debug, Clone)]
pub(super) struct MisplacedKey {
    pub(super) key: BranchKey,
    /// The unit the current count places the key in.
    pub(super) target: KeyPartitionTarget,
    /// Whether the unit released the key to its claimant and keeps it only until the claimant tells
    /// it to forget the key. A released key is no longer the unit's to answer for: a state read that
    /// may include it waits until the key is forgotten.
    pub(super) released: bool,
}

/// What one unit of a branch-keyed entity holds in its parametrizer's current epoch.
#[derive(Debug, Clone)]
pub(super) struct UnitHoldings {
    pub(super) parametrizer: ParametrizerName,
    pub(super) epoch: PartitionEpochNumber,
    /// Which start of the unit's part in the transition publishes these holdings.
    pub(super) start: HolderStart,
    /// Every key the unit holds, live or released and not yet forgotten, that the current count
    /// places in another unit, and every such key it forgot while its node has not stored that.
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
    /// The keys whose input the unit parks while it finds or claims them.
    pub(super) waiting: u64,
    /// How many of `misplaced` the unit released and keeps until it is told to forget them.
    pub(super) released: u64,
    /// Advances every time a key moves in or out of what the unit answers for: when it releases a
    /// key, forgets or drops a key it released, or installs a key it claimed. Each advance is
    /// published after the change it stamps is visible, so a state read that loads it before it
    /// reads the unit's state, and finds it unchanged after reading the other units, read every
    /// unit before or after each move between them.
    pub(super) moves: u64,
    /// What the registry stamped this publication with: every registration and publication of a
    /// unit's holdings on this node takes a newer revision, so a claimant waiting for a holder's
    /// part of the transition can name what it last learned.
    pub(super) revision: u64,
}

impl UnitHoldings {
    /// The keys the unit holds outside their partition whose fingerprints follow `after`, in
    /// fingerprint order.
    pub(super) fn misplaced_after(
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

    /// Waits until every unit of `asked` publishes holdings for `parametrizer` in `epoch` that hold,
    /// claim and park nothing outside their partition, and returns them. A unit that has published
    /// nothing in the epoch yet is waited for like one that still holds a key. Only the registry's
    /// own changes wake the wait, and a wait that is dropped leaves nothing registered.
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
                holdings.epoch == epoch && holdings.misplaced.contains_key(fingerprint)
            }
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

    /// Ends the publication of `key` alone.
    fn withdraw(&self, key: &BranchKeyFingerprint) {
        let mut holdings = UnitHoldings::clone(&self.published.load());
        holdings.misplaced.remove(key);
        self.publish(holdings);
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
/// A key the unit forgot for its claimant stays published until the unit's node has stored state
/// without it, because a crash before that brings the key back here. So a claimant that starts
/// again still finds the unit in its catalog, and the transition cannot retire while a restart
/// could undo a forget. A key that input confirmed as the unit's own leaves the publication at once,
/// whatever the unit forgot beside it, so that no claimant takes it away any more.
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
    /// The first revision of the unit's state without the keys it forgot, until its node has stored
    /// it or a newer one.
    unstored: Option<u64>,
    claimed: u64,
    released: u64,
    moves: u64,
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
        held: impl IntoIterator<Item = Option<BranchKey>>,
    ) -> Self {
        let mut misplaced = MisplacedKeys::new();
        for key in held {
            if !transition.misplaces(&key) {
                continue;
            }
            if let (Some(concrete), Some(target)) = (key.as_ref(), transition.target_of(&key)) {
                misplaced.insert(
                    concrete.fingerprint(),
                    MisplacedKey {
                        key: concrete.clone(),
                        target,
                        released: false,
                    },
                );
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
                released: 0,
                moves: 0,
                revision: 0,
            },
        );
        Self {
            parametrizer: transition.parametrizer.clone(),
            epoch: transition.epoch,
            start,
            misplaced,
            unstored: None,
            claimed: 0,
            released: 0,
            moves: 0,
            publication,
        }
    }

    /// Whether the unit holds a key outside its partition.
    pub(super) fn holds_misplaced(&self) -> bool {
        !self.misplaced.is_empty()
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
    /// any more, so its publication ends now, and does not wait until the keys the unit forgot are
    /// stored as gone. A key the unit had released and now runs again is a key it answers for once
    /// more, which is a move.
    pub(super) fn confirmed_here(&mut self, key: &Option<BranchKey>) {
        let Some(key) = key else {
            return;
        };
        let fingerprint = key.fingerprint();
        let removed = self.misplaced.remove(&fingerprint);
        if removed.is_some() && self.unstored.is_some() {
            self.publication.withdraw(&fingerprint);
        }
        if removed.is_some_and(|removed| removed.released) {
            self.released_dropped();
            self.moved();
        }
    }

    /// Whether the unit in `transition` whose holdings these are took `key` back since a claimant
    /// took it over, so that the claimant's forget no longer means what the unit holds.
    ///
    /// A forget can arrive long after the claim: its first request failed, or a backup held it back.
    /// The external partition an inherited key left may have given out an older record of it
    /// meanwhile, and that record brought the key back. Input has confirmed the key here then, and
    /// the unit's own partition names it again; its table shows a branch it gave away as draining,
    /// or not at all. The branch that runs here also has to be the named one, in the lifetime
    /// `running`: a timer's record can have resumed the one the claimant took over. A row has no
    /// lifetime. A table this node does not know decides nothing, so the unit keeps the key.
    pub(super) fn took_back(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
        running: Option<u64>,
    ) -> bool {
        if !transition.needs_key_lookup() || self.misplaced.contains_key(&key.fingerprint()) {
            return false;
        }
        let named = match runtime.transition_branch_incarnation(domain, transition, key) {
            Ok(Some(named)) => named,
            Ok(None) => return false,
            Err(_) => return true,
        };
        match running {
            Some(incarnation) => incarnation == named,
            None => true,
        }
    }

    /// Counts one key claimed into this unit: a key it answers for from now on, so a move.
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
        self.moved();
        self.publication.observe_claimed(&self.parametrizer, keys);
    }

    /// Marks `key` released to its claimant: the unit keeps it only until it is told to forget it,
    /// and no longer answers for it. A key outside the unit's holdings, or one it released already,
    /// changes nothing. Returns whether the holdings changed, so the caller publishes them before it
    /// answers the claimant.
    pub(super) fn released_one(&mut self, key: &Option<BranchKey>) -> bool {
        let Some(key) = key else {
            return false;
        };
        let fingerprint = key.fingerprint();
        let Some(held) = self.misplaced.get(&fingerprint) else {
            return false;
        };
        if held.released {
            return false;
        }
        let released = MisplacedKey {
            released: true,
            ..held.clone()
        };
        self.misplaced.insert(fingerprint, released);
        self.released = self
            .released
            .checked_add(1)
            .assured("a unit releases fewer keys than it holds");
        self.moved();
        true
    }

    /// Stamps that a key's released state reaches this unit, before the unit makes it visible to a
    /// state read: a read that captures the key here then reports a stamp past the one it found
    /// before the holder released it.
    pub(super) fn receiving_one(&mut self) {
        self.moved();
    }

    /// Advances the stamp of the moves the unit took part in.
    fn moved(&mut self) {
        self.moves = self
            .moves
            .checked_add(1)
            .assured("a unit takes part in fewer than 2^64 moves in one epoch");
    }

    /// Counts one released key the unit no longer keeps.
    fn released_dropped(&mut self) {
        self.released = self
            .released
            .checked_sub(1)
            .verified("the key was counted when it was released");
    }

    /// Drops every key `holds` says this unit no longer holds, and reports whether any was.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the owner's predicate reads only its own branch registry, \
                                   which it holds exclusively")
    )]
    pub(super) fn retain(&mut self, holds: impl Fn(&BranchKey) -> bool) -> bool {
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
            if let Some(removed) = self.misplaced.remove(fingerprint)
                && removed.released
            {
                self.released_dropped();
            }
        }
        // A key the unit no longer holds is one it no longer answers for, released or not.
        if !gone.is_empty() {
            self.moved();
        }
        !gone.is_empty()
    }

    /// Drops every key `holds` says this unit no longer holds, which its state lacks since
    /// `revision`, but goes on publishing those keys until [`Self::observe_stored`] is told of that
    /// revision or a newer one.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the owner's predicate reads only its own branch registry, \
                                   which it holds exclusively")
    )]
    pub(super) fn leave_once_stored(&mut self, revision: u64, holds: impl Fn(&BranchKey) -> bool) {
        if self.retain(holds) {
            self.unstored = Some(revision);
        }
    }

    /// Notes that the unit's state of `revision` is stored. Returns whether that ends the
    /// publication of keys the unit forgot, so its holdings are published again.
    pub(super) fn observe_stored(&mut self, revision: u64) -> bool {
        match self.unstored {
            Some(unstored) if unstored <= revision => {
                self.unstored = None;
                true
            }
            Some(_) | None => false,
        }
    }

    /// Publishes the unit's holdings with `claiming` claims in flight and `waiting` keys whose input
    /// it parks.
    pub(super) fn publish(&self, claiming: usize, waiting: usize) {
        let claiming =
            u64::try_from(claiming).assured("a unit claims fewer keys at once than it can address");
        let waiting =
            u64::try_from(waiting).assured("a unit parks fewer keys at once than it can address");
        self.publication.publish(UnitHoldings {
            parametrizer: self.parametrizer.clone(),
            epoch: self.epoch,
            start: self.start,
            misplaced: match self.unstored {
                Some(_) => self.publication.misplaced(),
                None => self.misplaced.clone(),
            },
            claimed: self.claimed,
            claiming,
            waiting,
            released: self.released,
            moves: self.moves,
            revision: 0,
        });
    }
}

/// What a state read of one unit takes from the unit's holdings while its parametrizer moves keys
/// between units: the stamp of the moves the unit took part in, and the keys it released and no
/// longer answers for. The read loads it before it reads the unit's state, so every move it misses
/// in that state advances the stamp past what it reports.
pub(crate) struct UnitMovesFence {
    holdings: StdArc<UnitHoldings>,
}

impl UnitMovesFence {
    /// The stamp of the moves the unit took part in, as the read found it.
    pub(crate) fn moves(&self) -> u64 {
        self.holdings.moves
    }

    /// Whether a read of `selection` includes no key the unit released and keeps only until its
    /// claimant tells it to forget the key: the claimant may answer for such a key already, and
    /// this unit no longer does, so a read that may include one waits until it is forgotten.
    pub(crate) fn admits(&self, selection: &nervix_models::StateInspectionBranchSelection) -> bool {
        match selection {
            nervix_models::StateInspectionBranchSelection::All => self.holdings.released == 0,
            nervix_models::StateInspectionBranchSelection::Unparametrized => true,
            nervix_models::StateInspectionBranchSelection::Branch(fingerprint) => {
                match self.holdings.misplaced.get(fingerprint) {
                    Some(held) => !held.released,
                    None => true,
                }
            }
        }
    }
}

impl Runtime {
    /// The fence a state read of `unit` keeps while its parametrizer moves keys between units, or
    /// nothing when this node publishes no holdings of the unit, as outside a partition transition.
    pub(crate) fn unit_moves_fence(&self, unit: &DomainNodeUnitRef) -> Option<UnitMovesFence> {
        let holdings = self.inner.partition_holdings.get(unit)?;
        Some(UnitMovesFence { holdings })
    }

    /// Whether `fence`, which a page of `unit` loaded before it read the unit's state, still holds
    /// once the page has read it: the unit took part in no move meanwhile, so everything the page
    /// read lies on one side of each move. A page whose unit moved a key meanwhile is refused.
    pub(crate) fn unit_moves_held(
        &self,
        unit: &DomainNodeUnitRef,
        fence: Option<&UnitMovesFence>,
    ) -> bool {
        let after = self.unit_moves_fence(unit);
        match (fence, after) {
            (None, None) => true,
            (Some(before), Some(after)) => before.moves() == after.moves(),
            _ => false,
        }
    }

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

    /// The holdings `units` publish for `parametrizer` in `epoch`, once every one of them holds,
    /// claims and parks nothing outside its partition: a leader's question about the units this node
    /// runs of a partition transition.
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

    /// One page of the keys `published` holds that the current count places in `claimant`, after
    /// `after`, with at most `limit` keys.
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
            std::mem::size_of::<PartitionCatalogKey>(),
        );
        let mut next = None;
        for (fingerprint, misplaced) in published.misplaced_after(after) {
            if misplaced.target != KeyPartitionTarget::Known(claimant) {
                continue;
            }
            if keys.len() == limit || !budget.include(Some(&misplaced.key), keys.len()) {
                next = keys.last().map(|key: &PartitionCatalogKey| key.fingerprint);
                break;
            }
            // A held key outside its partition is always concrete, so it always has fields.
            let fields = BranchKey::to_remote_key(&Some(misplaced.key.clone()));
            keys.push(PartitionCatalogKey {
                fingerprint: *fingerprint,
                key: fields,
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
                Ok(PartitionTransitionAnswer::Located(
                    holdings.misplaced.get(&fingerprint).map(|held| {
                        nervix_interconnect::PartitionKeyLocation {
                            origin: held.key.inherited_origin(),
                        }
                    }),
                ))
            }
            PartitionTransitionRequest::CatalogShard { subject, after } => {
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
                    std::mem::size_of::<PartitionCatalogKey>(),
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
            PartitionTransitionRequest::Forget { subject, keys } => {
                self.answer_partition_forget(&subject, keys).await
            }
        }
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
                let holder = self.processor_holder(subject)?;
                holder
                    .ask(subject, key, |reply| HolderStep::Release { time, reply })
                    .await?
            }
        };
        Ok(PartitionTransitionAnswer::Claim(outcome))
    }

    /// Asks the owner of the holding unit `subject` names to forget every key of `keys`, and
    /// returns once that unit's node has stored that it gave all of them away.
    ///
    /// The unit forgets the keys in memory at once and hands back the wait for the store, which
    /// this request waits out by itself, so the unit's loop goes on meanwhile. A unit that ends
    /// first leaves the request unconfirmed, and the claimant asks again.
    async fn answer_partition_forget(
        &self,
        subject: &PartitionClaimSubject,
        keys: Vec<PartitionCatalogKey>,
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
                        PartitionClaimStep::Forget,
                    )
                    .await?;
                }
            }
            ModelKind::Relay => {
                let commands = self.materialized_holder(subject)?;
                let stored = ask_holder(&commands, subject, |reply| {
                    RelayStateCommand::PartitionKey(RowHolderRequest {
                        epoch: subject.epoch,
                        step: RowHolderStep::Forget { keys, reply },
                    })
                })
                .await?;
                if !stored.reached().await {
                    return Err(RemoteOperationFailure::not_ready(subject.operation()));
                }
            }
            _ => {
                let holder = self.processor_holder(subject)?;
                let mut forgotten = Vec::with_capacity(keys.len());
                for named in keys {
                    nervix_primitives::task::consume_budget().await;
                    let key = claimed_key(subject, named.key)?;
                    forgotten.push(holder.ask(subject, key, HolderStep::Forget).await?);
                }
                // The unit can end and begin anew between two keys, and what it then stores does
                // not show that it forgot the first, so each key's own wait counts.
                for stored in forgotten {
                    nervix_primitives::task::consume_budget().await;
                    if !stored.reached().await {
                        return Err(RemoteOperationFailure::not_ready(subject.operation()));
                    }
                }
            }
        }
        Ok(PartitionTransitionAnswer::Forgotten)
    }

    /// The processor unit that `subject` names as the holder, while this node runs it.
    fn processor_holder(
        &self,
        subject: &PartitionClaimSubject,
    ) -> Result<ProcessorHolder, RemoteOperationFailure> {
        self.processor_unit(subject, subject.holder, |task| ProcessorHolder {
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
        let Some(execution) = self.inner.executions.get(&subject.domain) else {
            return Err(RemoteOperationFailure::unavailable(subject.operation()));
        };
        let unit = RelayUnitRef::new(RelayName::from(&subject.entity.identifier), subject.holder);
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

/// Where the claimants of one processor unit's keys take turns for a place among its commands.
///
/// A unit takes one command at a time, in the order they came, and any number of claimants can ask
/// it for a step at once. Were they all to wait among its commands, a checkpoint, or the report of
/// a claim of the unit's own, would wait behind every one of them. So only the claimant whose turn
/// it is waits there. Of the steps the unit has yet to take, another command then waits for two at
/// most: the one the channel holds, and the one of the claimant whose turn it is.
#[derive(Clone, Default)]
pub(super) struct ClaimStepTurn(Arc<Mutex<()>>);

/// A processor unit that holds keys, as the claimants of those keys reach it.
struct ProcessorHolder {
    commands: mpsc::Sender<ProcessorNodeCommand>,
    claim_turn: ClaimStepTurn,
}

impl ProcessorHolder {
    /// Asks the unit for the step on `key` that `step` builds around the unit's reply, and waits for
    /// its answer. The turn ends as soon as the unit's channel holds the step: what the step then
    /// waits for keeps no other claimant from asking.
    async fn ask<T>(
        &self,
        subject: &PartitionClaimSubject,
        key: Option<BranchKey>,
        step: impl FnOnce(HolderReply<T>) -> HolderStep,
    ) -> Result<T, RemoteOperationFailure> {
        let (reply, answer) = HolderReply::channel();
        let request = HolderKeyRequest {
            epoch: subject.epoch,
            key,
            step: step(reply),
        };
        let turn = self.claim_turn.0.lock().await;
        self.commands
            .send(ProcessorNodeCommand::PartitionKey(request))
            .await
            .means_shutdown("processor unit asked for a claim step");
        drop(turn);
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

/// The key a claimant of `subject` names to its holder.
fn claimed_key(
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
    /// publishes here differs from what it names, at once when it does now. A request answered
    /// while this node stops names no unit, so the asking node asks this node's next run instead.
    pub(crate) async fn partition_holdings_changed(
        &self,
        request: PartitionHoldingsAwaitedRequest,
    ) -> PartitionHoldingsAwaitedResponse {
        let registry = &self.inner.partition_holdings;
        let mut changes = registry.subscribe();
        let mut saves = self.inner.node_save.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            // Marked seen before the units are read, so a change after the read wakes the wait.
            changes.mark_unchanged();
            if *saves.borrow_and_update() != NodeSave::Serving {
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
                save = saves.changed() => {
                    if save.is_err() {
                        // The runtime that announces is gone with its node, whose stop ends the
                        // request that waits here.
                        std::future::pending::<()>().await;
                    }
                }
            }
        }
    }
}

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
mod tests {
    use std::collections::BTreeMap;

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_interconnect::{PartitionClaimOutcome, PartitionClaimSubject, PartitionReleaseTime};
    use nervix_models::{
        CheckpointLineage, ClusterSchedule, DomainName, DomainNodeRef, DomainNodeUnitRef,
        ModelKind, ModelName, NodeRef, ParametrizerName, PartitionEpochNumber,
        StateInspectionBranchSelection, Unit,
    };
    use nervix_primitives::sync::mpsc;
    use nervix_recovery::NoReceiver as _;

    use super::{
        ClaimStepTurn, HolderStart, HolderStep, KeyPartitionTarget, MisplacedKey, MisplacedKeys,
        ProcessorHolder, ProcessorNodeCommand, Runtime, UnitHoldings, UnitHoldingsPublication,
        UnitMovesFence,
    };
    use crate::{
        registry::PlannedClusterRevision,
        runtime::{
            BranchKey,
            relay_interaction::RELAY_INTERACTION_COMMAND_CAPACITY,
            test_fixtures::{named, scheduled_single_partition},
        },
        runtime_schema::RuntimeValue,
    };

    fn tenant(name: &str) -> BranchKey {
        BranchKey::from_fields([(named("tenant"), RuntimeValue::String(name.to_string()))])
            .assured("one typed fixture field forms a concrete key")
    }

    /// The holdings of a unit that holds `live` outside its partition and released `released`.
    fn fence(live: &[&str], released: &[&str]) -> UnitMovesFence {
        let mut misplaced = MisplacedKeys::new();
        for (names, is_released) in [(live, false), (released, true)] {
            for name in names {
                let key = tenant(name);
                misplaced.insert(
                    key.fingerprint(),
                    MisplacedKey {
                        key,
                        target: KeyPartitionTarget::Known(Unit::partition(5)),
                        released: is_released,
                    },
                );
            }
        }
        UnitMovesFence {
            holdings: nervix_primitives::sync::StdArc::new(UnitHoldings {
                parametrizer: ParametrizerName::parse("by_tenant")
                    .assured("the test parametrizer name is valid"),
                epoch: PartitionEpochNumber::FIRST.next(),
                start: crate::runtime::test_fixtures::holder_start(1),
                misplaced,
                claimed: 0,
                claiming: 0,
                waiting: 0,
                released: u64::try_from(released.len()).assured("a fixture count fits u64"),
                moves: 3,
                revision: 0,
            }),
        }
    }

    /// A unit answers for the keys it holds and has not released: a read that may include a key it
    /// released, a read of every branch or that key's own lookup, waits until the key is forgotten,
    /// while a lookup of another key, and the unparametrized state, is answered.
    #[test]
    fn a_read_that_may_include_a_released_key_waits_and_any_other_read_is_answered() {
        let moving = fence(&["beta"], &["acme"]);
        assert!(!moving.admits(&StateInspectionBranchSelection::All));
        assert!(!moving.admits(&StateInspectionBranchSelection::Branch(
            tenant("acme").fingerprint()
        )));
        assert!(moving.admits(&StateInspectionBranchSelection::Branch(
            tenant("beta").fingerprint()
        )));
        assert!(moving.admits(&StateInspectionBranchSelection::Branch(
            tenant("eta").fingerprint()
        )));
        assert!(moving.admits(&StateInspectionBranchSelection::Unparametrized));
        assert_eq!(
            moving.moves(),
            3,
            "the fence reports the stamp its holdings publish"
        );
        let settled = fence(&["beta"], &[]);
        assert!(
            settled.admits(&StateInspectionBranchSelection::All),
            "a unit that released nothing answers a read of every branch"
        );
    }

    /// Any number of claimants can ask a unit for a step at once, and a command that comes after all
    /// of them is taken third at the latest. Every claimant still gets its answer.
    #[nervix_primitives::test]
    async fn a_command_goes_before_all_but_two_of_the_claimants_that_ask_the_unit_for_a_step() {
        const CLAIMANTS: usize = 8;
        let (commands, mut unit) = mpsc::channel(RELAY_INTERACTION_COMMAND_CAPACITY);
        let holder = ProcessorHolder {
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
        let publication = UnitHoldingsPublication::register(
            &runtime,
            DomainNodeUnitRef::new(
                DomainNodeRef::node_in(
                    DomainName::parse("payments").assured("the test domain name is valid"),
                    ModelKind::Deduplicator,
                    ModelName::parse("distinct_events").assured("the test entity name is valid"),
                ),
                Unit::partition(1),
            ),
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
                released: 0,
                moves: 0,
                revision: 0,
            },
        );
        drop(runtime);
        assert!(
            state.upgrade().is_none(),
            "a unit's holdings publication kept its node's runtime alive"
        );
        // Ending after its node's state, the publication finds nothing left to withdraw.
        drop(publication);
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
}
