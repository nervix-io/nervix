//! What a partition owner keeps only while its parametrizer's partition count changes.
//!
//! Layer: data plane.
//!
//! - **Owns.** An owner's part in one partition transition, as one value that ends as a whole: where
//!   both counts place a key, the keys the owner holds outside their partition and publishes for
//!   claimants, which claimant it gave one to, whether they may leave once they are idle, whether it
//!   settled every key its claim catalog named, and which nodes may keep state of the keys it takes
//!   over. Which of the branches in its registry live in another partition by now, and which of them
//!   another one may still have, also as far as an earlier owner took part in that. What of that
//!   goes on in the next transition when it begins before this one ended. How the partition services
//!   of a node leave a
//!   retired transition, and whether an owner left the one a claimant still asks it about. Whether
//!   every node knows the branches that a partition's table names.
//! - **Depends on.** The installed partition services and the tables they show, the question to a
//!   partition's owner, the transition a unit's plan carries, the nodes an execution revision runs
//!   each unit on and the holdings a unit publishes.
//! - **Must not know.** How the leader finds a transition settled, how a claimed key's lifetime moves
//!   between partitions, or Plexus text.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::collections::BTreeMap;

use nervix_branches::{EpochLifetimes, inherited_copy_standing};
use nervix_models::InheritedCopyStanding;

use super::{confirmation::OwnersWord, copy_home::KeyInUse, *};
use crate::runtime::partition_claims::{GivenKey, KeyPartitionTarget};

/// A partition transition held aside until a local entity swap passes its point of no return,
/// together with whether an inherited transition carried `catalog_done` from the previous epoch.
/// Per-branch `pending_forget` and `staged_given` state lives on the owner's [`BranchTable`].
pub(super) struct PendingOwnerTransition {
    pub(super) unit: UnitPartitionTransition,
    pub(super) keepers: Arc<BranchStateKeepers>,
    pub(super) resumed: bool,
    pub(super) carried_catalog_done: bool,
}

/// The nodes that may keep state of a parametrizer's branches while its partition count changes, by
/// the unit they run. The owners of its partitions on one node share one value.
///
/// Such a node deletes its state of a key once it knows the tables of all partitions and none of
/// them names the key. So a partition that took a key over has the former one forget it only after
/// each of these nodes learned that the key is in its new partition.
#[derive(Debug, Default)]
pub(super) struct BranchStateKeepers {
    by_unit: BTreeMap<Unit, BTreeSet<ClusterNodeName>>,
}

impl BranchStateKeepers {
    /// The nodes other than `local` that `revision` has run units which keep state per key, for each
    /// parametrizer whose partition count changes.
    ///
    /// A part without such state, and an entry point, only read the tables and have nothing to lose.
    /// The parametrizer's own units keep a key's lifetime, which the claim itself moves. The node
    /// `local` knows what its own owners decide before any other node does.
    pub(super) fn scheduled_by(
        revision: &ExecutionRevision,
        local: &ClusterNodeName,
    ) -> BTreeMap<ParametrizerName, Arc<Self>> {
        let mut keepers = BTreeMap::<ParametrizerName, Self>::new();
        for node in revision.nodes.values() {
            let Some(transition) = &node.partition_transition else {
                continue;
            };
            if node.parametrizer.is_some() {
                continue;
            }
            let of_parametrizer = keepers.entry(transition.parametrizer.clone()).or_default();
            for (unit, keeper) in node.unit_execution_nodes() {
                if keeper != *local {
                    of_parametrizer.add(unit, keeper);
                }
            }
        }
        keepers
            .into_iter()
            .map(|(parametrizer, keepers)| (parametrizer, Arc::new(keepers)))
            .collect()
    }

    /// Adds `keeper`, which runs `unit`.
    pub(super) fn add(&mut self, unit: Unit, keeper: ClusterNodeName) {
        self.by_unit.entry(unit).or_default().insert(keeper);
    }
}

/// An owner's part in its parametrizer's partition transition. Every field serves only the
/// transition, so they begin together and end together.
pub(super) struct OwnerTransition {
    pub(super) unit: UnitPartitionTransition,
    /// Who may keep state of the keys this partition takes over, as the applied schedule has it.
    keepers: Arc<BranchStateKeepers>,
    holdings: HoldingsTracker,
    /// How far this owner is with the claim catalog of each partition that may hold a key for it,
    /// where the count decides a key's place.
    catalogs: BTreeMap<Unit, ClaimCatalog>,
    /// How many passes over the claim catalogs of an inherited count were asked for, and which of
    /// those passes finished with every cataloged key taken over.
    inherited_catalog: InheritedCatalogDemand,
    /// When this owner first scanned for idle branches in the transition.
    first_scan: Option<Timestamp>,
    /// Whether a claimant took a key over from this partition since its last expiry scan.
    gave_since_scan: bool,
    /// Whether this owner began during the change, with what is stored of the partition.
    ///
    /// That names the partition's branches alone, and so does the copy that a move or a forced
    /// recovery starts from. So a claimant may have taken over any branch outside its place, and
    /// the partition that any other one came from may have yet to forget it.
    resumed: bool,
}

/// How many passes over the claim catalogs of an inherited count were asked for, and which of
/// those passes finished with every cataloged key taken over.
///
/// Tracking pass numbers instead of one boolean keeps a takeover question that arrived while a pass
/// was already reading or settling keys from being overwritten when that earlier pass finishes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct InheritedCatalogDemand {
    requested: u64,
    completed: u64,
}

impl InheritedCatalogDemand {
    fn initial(needed: bool) -> Self {
        Self {
            requested: u64::from(needed),
            completed: 0,
        }
    }

    fn request(&mut self) {
        self.requested = self
            .requested
            .checked_add(1)
            .assured("an owner reconciles inherited catalogs fewer than 2^64 times");
    }

    fn due(self) -> Option<u64> {
        (self.requested > self.completed).then_some(self.requested)
    }

    fn complete(&mut self, pass: u64) {
        self.completed = self.completed.max(pass);
    }

    fn mark_finished(&mut self) {
        self.completed = self.requested;
    }

    fn is_finished(self) -> bool {
        self.completed >= self.requested
    }
}

/// How far a partition's owner is with the keys that another partition holds for it, as that one's
/// claim catalog names them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClaimCatalog {
    /// It has yet to go through them.
    Unread,
    /// It marked each key it already had as one that the other partition has yet to forget, but a key
    /// is left that it could not take over.
    Unfinished,
    /// It has every key. Before it read the catalog, the owner of the other partition was `heard`
    /// from last.
    ///
    /// A node shows a catalog only once it goes by the current count for good, so the other partition
    /// gets no further key for this one. But it can start again, from a copy of its branches that is
    /// older than the last forget it confirmed. It keeps the keys which that copy still names, and
    /// the change cannot end, until it is asked to forget them once more. Its next owner tells this
    /// node its complete table as it begins. So the catalog is due again once that owner was heard
    /// from.
    Finished { heard: Option<OwnersWord> },
}

impl ClaimCatalog {
    /// Whether the catalog has to be read now, while `heard` is the last word of the partition that
    /// has it. A partition whose next owner has yet to say anything keeps nobody waiting for it.
    fn is_due(self, heard: Option<OwnersWord>) -> bool {
        match self {
            Self::Unread | Self::Unfinished => true,
            Self::Finished { heard: before } => heard.is_some() && heard != before,
        }
    }
}

/// A claim catalog that a partition's owner has to read now.
pub(super) struct DueCatalog {
    /// The partition that has it.
    pub(super) holder: Unit,
    /// Whether this owner had every key of that partition already. One that it does not have now has
    /// ended since, so it may not take it over any more.
    pub(super) had_every_key: bool,
    /// What this node last heard from the owner of that partition before the catalog is read.
    heard: Option<OwnersWord>,
}

/// A partition's table as this node held it when it asked the partition's owner, which has answered
/// since.
///
/// An owner tells its followers of a branch in one round, which can reach this node before another
/// one, and it answers no question during a round. So every node that round got to knows each branch
/// this table names. One it did not get to, because the node was out of reach or the round ended
/// early, gets the complete table before the owner answers that node's next question.
pub(in crate::runtime) struct AnnouncedTable {
    table: StdArc<BranchTableView>,
}

impl AnnouncedTable {
    /// Whether the table names the lifetime in which `used` is in use.
    pub(in crate::runtime) fn names(&self, used: &KeyInUse) -> bool {
        match self.table.entry(&used.key) {
            Some(entry) => entry.incarnation == used.incarnation,
            None => false,
        }
    }
}

impl OwnerTransition {
    /// Begins the part partition `subject` has in the transition of `unit`, and publishes which of
    /// the branches in `registry` it holds outside their partition. `keepers` may keep state of the
    /// parametrizer's branches.
    #[cfg(test)]
    pub(super) fn begin(
        runtime: &Runtime,
        subject: &BranchPartitionSubject,
        unit: UnitPartitionTransition,
        keepers: Arc<BranchStateKeepers>,
        registry: &BranchRegistry<BranchKey, BranchWasmStates>,
    ) -> Self {
        Self::begin_with_given(
            runtime,
            subject,
            unit,
            keepers,
            registry,
            std::iter::empty(),
        )
    }

    /// Begins the part partition `subject` has in the transition of `unit`, preserving any branches
    /// that a previous run of this partition already gave away (`given`) and still keeps draining
    /// until their claimant forgets them. `keepers` may keep state of the parametrizer's branches.
    pub(super) fn begin_with_given(
        runtime: &Runtime,
        subject: &BranchPartitionSubject,
        unit: UnitPartitionTransition,
        keepers: Arc<BranchStateKeepers>,
        registry: &BranchRegistry<BranchKey, BranchWasmStates>,
        given: impl IntoIterator<Item = (BranchKey, GivenKey)>,
    ) -> Self {
        let holdings = HoldingsTracker::begin_with_given(
            runtime,
            partition_key(subject),
            &unit,
            registry.snapshot_entries().into_iter().map(|entry| {
                let standing = inherited_copy_standing(
                    entry.key.inherited_origin().map(|origin| origin.epoch),
                    entry.incarnation,
                    entry.claimed_in,
                );
                (Some(entry.key), standing)
            }),
            given,
        );
        let mut catalogs = BTreeMap::new();
        if unit.is_current_unit() && !unit.needs_key_lookup() {
            for holder in unit.catalog_peers() {
                catalogs.insert(holder, ClaimCatalog::Unread);
            }
        }
        // A partition only the previous count has takes over no key. An inherited key is taken over
        // once its producer shows where it lies. So a catalog names one only when it was given to
        // this partition before, and this owner has yet to learn of that. Where the count decides a
        // key's place, `catalogs` tracks each holder separately.
        let inherited_catalog =
            InheritedCatalogDemand::initial(unit.is_current_unit() && unit.needs_key_lookup());
        Self {
            unit,
            keepers,
            holdings,
            catalogs,
            inherited_catalog,
            first_scan: None,
            gave_since_scan: false,
            resumed: false,
        }
    }

    /// The part of an owner that goes on with what is stored of its partition.
    pub(super) fn resumed(mut self) -> Self {
        self.resumed = true;
        self
    }

    /// The claim catalogs that this owner of a partition in `domain` has to read now.
    pub(super) fn due_catalogs(&self, runtime: &Runtime, domain: &DomainName) -> Vec<DueCatalog> {
        let mut due = Vec::new();
        for (holder, catalog) in &self.catalogs {
            // Read before the catalog is, so an owner that begins meanwhile is heard from later.
            let heard = runtime.last_word_of(&self.unit.partition_of(domain, *holder));
            if catalog.is_due(heard) {
                due.push(DueCatalog {
                    holder: *holder,
                    had_every_key: matches!(catalog, ClaimCatalog::Finished { .. }),
                    heard,
                });
            }
        }
        due
    }

    /// Notes that this owner went through every key of the catalog `read`. It marked each one it had
    /// already, and settled the others, unless `every_key_settled` says that one is left.
    pub(super) fn went_through_catalog(&mut self, read: &DueCatalog, every_key_settled: bool) {
        let catalog = if every_key_settled {
            ClaimCatalog::Finished { heard: read.heard }
        } else if read.had_every_key {
            // It stays due as it is, because the other partition's owner was heard from since.
            return;
        } else {
            ClaimCatalog::Unfinished
        };
        self.catalogs.insert(read.holder, catalog);
    }

    /// Asks for a pass over the claim catalogs of an inherited count that begins after this call.
    pub(super) fn request_inherited_catalog_pass(&mut self) {
        self.inherited_catalog.request();
    }

    /// The pass number to record when an inherited-catalog reconciliation starting now finishes, or
    /// nothing while no pass is due.
    pub(super) fn due_inherited_catalog_pass(&self) -> Option<u64> {
        self.inherited_catalog.due()
    }

    /// Records that the inherited-catalog pass started for `pass` finished with every cataloged key
    /// taken over.
    pub(super) fn finish_inherited_catalog_pass(&mut self, pass: u64) {
        self.inherited_catalog.complete(pass);
    }

    pub(super) fn mark_inherited_catalogs_finished(&mut self) {
        self.inherited_catalog.mark_finished();
    }

    fn inherited_catalogs_finished(&self) -> bool {
        self.inherited_catalog.is_finished()
    }

    #[cfg(test)]
    pub(super) fn has_finished_catalogs(&self) -> bool {
        self.inherited_catalog.is_finished()
            && self
                .catalogs
                .values()
                .all(|catalog| matches!(catalog, ClaimCatalog::Finished { .. }))
    }

    /// Follows a newly applied schedule that keeps this owner. From now on `keepers` may keep state
    /// of the branches, and nobody waits any longer for a node that runs none of their parts.
    pub(super) fn reschedule(&mut self, keepers: Arc<BranchStateKeepers>) {
        self.keepers = keepers;
    }

    /// The nodes that may keep state of the keys in partition `unit`, if there are any besides this
    /// one.
    pub(super) fn keepers_of(&self, unit: Unit) -> Option<&BTreeSet<ClusterNodeName>> {
        self.keepers.by_unit.get(&unit)
    }

    /// Which start of the partition's part in the transition this is. Every key the partition gives
    /// away names it.
    pub(super) fn start(&self) -> HolderStart {
        self.holdings.start()
    }

    /// Whether this partition counts `key` among those it holds outside their place.
    pub(super) fn holds_outside_place(&self, key: &BranchKey) -> bool {
        self.holdings.needs_confirmation(&Some(key.clone()))
    }

    /// Whether a claimant may have taken the branch of `key` over from an earlier owner of the
    /// partition, so that it goes on elsewhere although this one still has it.
    pub(super) fn may_have_given_away(&self, key: &BranchKey) -> bool {
        self.resumed && self.holds_outside_place(key)
    }

    /// Whether every branch this partition holds outside its place counts as given away.
    ///
    /// Where the count places the keys, another partition takes each of them over, or an earlier
    /// owner gave it away already. An inherited key may stay, so it is this partition's own until a
    /// claimant asks for it.
    fn gave_all_misplaced_away(&self) -> bool {
        self.resumed && !self.unit.needs_key_lookup()
    }

    /// Whether an earlier owner of the partition may have taken `key` over from another partition
    /// that has yet to forget it. That one's claim catalog names such a key, and this owner marks it
    /// once it reads that.
    fn may_owe_forget(&self, key: &BranchKey) -> bool {
        if !self.resumed {
            return false;
        }
        let Ok(former) = self.unit.previous.unit_of(&Some(key.clone())) else {
            return false;
        };
        self.catalogs.get(&former) == Some(&ClaimCatalog::Unread)
    }

    /// Input of the current epoch reached this partition with `key`. Under inherited partitioning,
    /// a key held since before the change in a surviving partition therefore stays here and is no
    /// longer pending, while a report carrying an earlier epoch's origin (such as timer output from
    /// a branch that has not seen new input yet) leaves the key pending for claimants. Under direct
    /// partitioning, the count itself places every key and a misplaced key is never confirmed here.
    pub(super) fn confirm(&mut self, key: &BranchKey) {
        if !self.unit.is_current_unit()
            || !self.unit.needs_key_lookup()
            || !key.is_of_epoch(self.unit.epoch)
        {
            return;
        }
        let key = Some(key.clone());
        if self.holdings.needs_confirmation(&key) {
            self.holdings.confirmed_here(&key);
            self.holdings.publish(0, 0);
        }
    }

    /// Numbers the lifetime that begins next in `registry`, this owner's, above every lifetime given
    /// before the change. While records of a key can reach several partitions, another one of them may
    /// go on with the branch the key had before, and the two are told apart by their numbers.
    pub(super) fn number_next_branch<S>(&self, registry: &mut BranchRegistry<BranchKey, S>) {
        if self.unit.needs_key_lookup() {
            registry.number_from(EpochLifetimes::of(self.unit.epoch).first());
        }
    }

    /// Notes that a claimant takes a key over from this partition.
    pub(super) fn gave_one(&mut self) {
        self.gave_since_scan = true;
    }

    /// Notes that the partition `claimant` asked for `key` with the handle `asked_with`, and that
    /// the key goes there. Its catalog names the key from now on. Returns whether what this
    /// partition remembers about the handover changed.
    pub(super) fn give_to(&mut self, claimant: Unit, asked_with: &BranchKey) -> bool {
        let given = GivenKey {
            claimant,
            asked_for: asked_with.inherited_origin(),
        };
        if self.holdings.gave(asked_with, given) {
            self.holdings.publish_key(asked_with, 0, 0);
            true
        } else {
            false
        }
    }

    /// How this partition gave `key` away, while it keeps the key only until the claimant has it
    /// forgotten. Only an inherited key can still be asked for here then: the external partition it
    /// left may hold older records of it. Where the count computes a key's place, nobody else asks.
    fn given(&self, key: &BranchKey) -> Option<GivenKey> {
        match self.holdings.target_of(key) {
            Some(KeyPartitionTarget::Given(given)) => Some(given),
            Some(KeyPartitionTarget::Known(_) | KeyPartitionTarget::Unknown) | None => None,
        }
    }

    /// How this partition gave `key` away, for a checkpoint of its registry while the key drains.
    pub(super) fn given_for_checkpoint(&self, key: &BranchKey) -> Option<GivenKey> {
        match self.holdings.target_of(key) {
            Some(KeyPartitionTarget::Given(given)) => Some(given),
            Some(KeyPartitionTarget::Known(claimant)) => Some(GivenKey {
                claimant,
                asked_for: None,
            }),
            Some(KeyPartitionTarget::Unknown) | None => None,
        }
    }

    /// Begins the scan at `now` for branches idle longer than `ttl`. Returns whether it passes over
    /// the ones this partition holds outside their place.
    ///
    /// Their records go to another partition now, so they look idle here however active they are.
    /// Where the count decides a key's place, that partition takes all of them over, and expires
    /// the idle ones itself. An inherited key is taken over only for a record of it, and one without
    /// records has to leave here, or the transition would never end. Two things show that a record
    /// may still be on its way:
    ///
    /// - The change began less than one TTL ago. The reader of a new external partition may only be
    ///   starting, so the key's idle time counts from no earlier than the change.
    /// - Keys still leave this partition. An entry point places one key after another, and each may
    ///   have to be taken over first, so a record of another key may wait behind them. Every key
    ///   leaves once, so that ends.
    pub(super) fn begin_expiry_scan(&mut self, now: Timestamp, ttl: std::time::Duration) -> bool {
        let keys_are_leaving = std::mem::take(&mut self.gave_since_scan);
        let first_scan = *self.first_scan.get_or_insert(now);
        // A domain clock set back to before the first scan is no sign of idleness either.
        let just_began = match now.duration_since(first_scan) {
            Some(elapsed) => elapsed < ttl,
            None => true,
        };
        keys_are_leaving || just_began || !self.unit.needs_key_lookup()
    }

    /// Whether a claimant took a key over from this partition since its last expiry scan began.
    pub(super) fn gave_since_scan(&self) -> bool {
        self.gave_since_scan
    }

    /// Counts one key this owner took over from another partition.
    pub(super) fn claimed_one(&mut self) {
        self.holdings.claimed_one();
        self.holdings.publish(0, 0);
    }

    /// Notes that this owner took over `key`, as a catalog named it. The catalog names the record
    /// that the key was given for. Where that is one of this epoch, or the count computes the key's
    /// place, the key is where it belongs. Otherwise only its next record shows that, so the key
    /// counts as held outside its place until then, and the partition the record comes to still
    /// finds the branch here.
    pub(super) fn claimed_from_catalog(&mut self, key: &BranchKey) {
        if !self.unit.shows_place_here(key) {
            self.holdings
                .hold_unplaced(key, InheritedCopyStanding::Claimed);
            self.holdings.publish_key(key, 0, 0);
        }
    }

    /// Withdraws `keys`, whose branches left the partition, from what it publishes as held outside
    /// their place.
    pub(super) fn withdraw(&mut self, keys: &[BranchKey]) {
        if self.holdings.withdraw(keys) {
            self.holdings.publish(0, 0);
        }
    }

    /// Keep a forgotten key in the published holdings until the saved registry without it reaches
    /// every replica assigned to this partition.
    pub(super) fn forgot(&mut self, registry: &BranchRegistry<BranchKey, BranchWasmStates>) {
        self.holdings
            .leave_once_replicated(registry.version(), |key| registry.contains_key(key));
    }

    /// The partition's store no longer names any forgotten key at or before `revision`.
    pub(super) fn stored_forgets(&self, revision: u64) {
        self.holdings.observe_stored(revision);
    }

    /// A saved registry without the forgotten keys reached the partition's assigned replicas.
    pub(super) fn confirmed_forgets(&mut self, revision: u64) {
        if self.holdings.observe_replicated(revision) {
            self.holdings.publish(0, 0);
        }
    }

    /// Re-registers this transition's holdings publication after a failed later epoch rolled back.
    pub(super) fn restore_holdings(&self) {
        self.holdings.restore_registration();
    }
}

impl ParametrizerPartition {
    /// Whether the branch of `key` lives in another partition by now, or is about to. It only waits
    /// here until that one has it forgotten. So it takes no room here, makes none, and counts there
    /// alone.
    pub(super) fn gave_away(&self, key: &BranchKey) -> bool {
        match &self.transition {
            Some(transition) if transition.gave_all_misplaced_away() => {
                transition.holds_outside_place(key)
            }
            Some(_) | None => self.table.is_released(key),
        }
    }

    /// Whether the partition the branch of `key` was taken over from has yet to forget it, or may
    /// have to, as far as this owner knows. The branch's entry is all that remembers to ask, so the
    /// branch neither expires nor makes room for another one until then. Nothing has to be asked any
    /// more once the transition retired.
    pub(super) fn owes_forget(&self, key: &BranchKey) -> bool {
        let Some(transition) = &self.transition else {
            return false;
        };
        self.table.owed_forget(key).is_some()
            || (transition.may_owe_forget(key) && self.table.is_restored(key))
    }

    /// Whether a claim keeps the branch of `key` in this partition, however idle it is and however
    /// full the partition: it is still to be forgotten, here or where it came from.
    pub(super) fn is_kept_for_claim(&self, key: &BranchKey) -> bool {
        self.gave_away(key) || self.owes_forget(key)
    }

    /// Pins the branches this partition gave away, as far as its owner can tell when it begins. One
    /// that saw the change begin gave none away yet, and pins each as a claimant takes it over.
    pub(super) fn pin_given_away(&mut self) {
        let given_away = self
            .registry
            .least_recent(self.registry.unpinned_len(), |key| !self.gave_away(key));
        self.registry.pin(&given_away);
    }

    /// Puts the branches that no claim keeps here any longer back among the others, as the first
    /// ones to leave. The partition's next trim ends as many as it holds beyond its share.
    pub(super) fn unpin_settled(&mut self) {
        let settled = self
            .registry
            .pinned_keys(|key| !self.is_kept_for_claim(key));
        self.registry.unpin(&settled);
    }

    /// Withdraws the mark that the partitions `owed` names have yet to forget the branch of `key`.
    /// So a branch that was due can leave now.
    pub(super) fn confirm_forgotten(&mut self, key: &BranchKey, owed: &Arc<OwedForget>) {
        self.table.confirm_forgotten(key, owed);
        if !self.is_kept_for_claim(key) {
            self.registry.unpin(std::slice::from_ref(key));
        }
    }

    /// Whether records of a key can still reach the partition it was taken over from.
    ///
    /// Where the count places the keys, all records of a key go to its new partition. Where Kafka or
    /// Pulsar places them, older records of the key can be unread in its former external partition.
    pub(super) fn former_partition_takes_records(&self) -> bool {
        match &self.transition {
            Some(transition) => transition.unit.needs_key_lookup(),
            None => false,
        }
    }

    /// The partition that this one gave the branch of `key` to, while the branch only waits here to
    /// be forgotten and a record can still ask for it, here or in a third partition.
    pub(super) fn given_to(&self, key: &BranchKey) -> Option<Unit> {
        self.given(key).map(|given| given.claimant)
    }

    /// How this partition gave the branch of `key` away, while [`Self::given_to`] names one.
    fn given(&self, key: &BranchKey) -> Option<GivenKey> {
        if !self.table.is_released(key) {
            return None;
        }
        self.transition.as_ref()?.given(key)
    }

    /// Whether the partition `claimant` may take the branch of `key` over from this one, or have it
    /// forgotten here. Where the count decides a key's place, only the partition it names may.
    ///
    /// Where a key lies otherwise shows only with the records the claimant got. The key's own origin
    /// does not tell: a claimant that learned of the key from a catalog, or took it over before the
    /// count changed again, names an external partition the key has left since.
    pub(super) fn may_give(&self, key: &BranchKey, claimant: Unit) -> bool {
        let Some(transition) = &self.transition else {
            return false;
        };
        transition.unit.needs_key_lookup()
            || transition.unit.current.unit_of(&Some(key.clone())).ok() == Some(claimant)
    }

    /// Goes on with what `former`, this node's owner of the same partition in the epoch before, had
    /// under way: the keys it gave away and still keeps, the forgets it still owes, and whether
    /// another partition may have a key for it that it has yet to learn of.
    ///
    /// Only an inherited count can change again before its last change has ended. Without this, an
    /// older record would find a key it gave away as one that lives here, and nobody would have the
    /// copies forgotten that it took keys over from. A key given to a partition that the new count
    /// lacks counts as held here again: that one takes over nothing any more, and no record may wait
    /// for it.
    pub(super) fn continue_claims(&mut self, former: &Self) {
        let Some(transition) = self.transition.as_mut() else {
            return;
        };
        if !transition.unit.needs_key_lookup() {
            return;
        }
        let Some(former_transition) = &former.transition else {
            // Every key had its place before this change, so none was given to this partition.
            transition.mark_inherited_catalogs_finished();
            return;
        };
        if former_transition.inherited_catalogs_finished() {
            transition.mark_inherited_catalogs_finished();
        }
        let current_units = transition.unit.current.units();
        let mut gave = false;
        for key in former.table.branches.keys() {
            let Some(entry) = former.table.branches.get(key) else {
                continue;
            };
            let given = former
                .given(key)
                .filter(|given| current_units.contains(&given.claimant));
            if given.is_none() && entry.pending_forget.is_none() {
                continue;
            }
            if self.table.entry(key).is_none() {
                continue;
            }
            self.table.owe_forget(key, entry.pending_forget.clone());
            if let Some(given) = given {
                self.table.release(key);
                gave |= transition.holdings.gave(key, given);
            }
        }
        if gave {
            // Every key comes from this partition's table. Publishing them in one pass also keeps
            // removals waiting for replica confirmation visible across the continuing transition.
            transition
                .holdings
                .publish_keys(former.table.branches.keys(), 0, 0);
        }
    }

    /// Stages in-flight inherited claims from `former` directly onto this owner's [`BranchTable`]
    /// so [`Runtime::commit_swapped_parametrizer_partitions`] can begin the transition with them
    /// once the swap commits. Returns whether `catalog_done` carries over.
    pub(super) fn stage_claims_from(
        &mut self,
        former: &Self,
        unit: &UnitPartitionTransition,
    ) -> bool {
        if !unit.needs_key_lookup() {
            return false;
        }
        let Some(former_transition) = &former.transition else {
            return true;
        };
        let current_units = unit.current.units();
        for key in former.table.branches.keys() {
            let Some(entry) = former.table.branches.get(key) else {
                continue;
            };
            let given = former
                .given(key)
                .filter(|given| current_units.contains(&given.claimant));
            if given.is_none() && entry.pending_forget.is_none() {
                continue;
            }
            if self.table.entry(key).is_none() {
                continue;
            }
            self.table.owe_forget(key, entry.pending_forget.clone());
            if let Some(given) = given {
                self.table.release(key);
                self.table.stage_given(key, given);
            }
        }
        former_transition.inherited_catalogs_finished()
    }
}

impl UnitPartitionTransition {
    /// The partition `unit` of the parametrizer in `domain`, in the epoch of the change.
    pub(super) fn partition_of(&self, domain: &DomainName, unit: Unit) -> BranchPartitionSubject {
        BranchPartitionSubject {
            domain: domain.clone(),
            parametrizer: self.parametrizer.clone(),
            unit,
            epoch: self.epoch,
        }
    }
}

impl Runtime {
    /// What this node last heard from the owner of `partition`, once it has a table of it.
    fn last_word_of(&self, partition: &BranchPartitionSubject) -> Option<OwnersWord> {
        let service = self.branch_partition_service(partition).ok()?;
        service.last_word()
    }

    /// This node's table of the partition `unit` under the current count of `transition`, once every
    /// node knows what it names. It asks the partition's owner once, and fails when that owner does
    /// not answer.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a unit that offers the keys it holds outside their partition asks once per \
                      partition and expiry scan, and again only for a key that came in since"
        )
    )]
    pub(in crate::runtime) async fn announced_table(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        unit: Unit,
    ) -> error_stack::Result<AnnouncedTable, BranchOwnershipError> {
        let service = self.branch_partition_service(&transition.partition_of(domain, unit))?;
        let table = service.view.load_full();
        if service.decides_here {
            // A round keeps the owner locked until it ends. An owner staged for an uncommitted
            // local swap has not announced a table yet.
            let owner = self.installed_partition_owner(&service).await;
            if owner.as_ref().is_none_or(|owner| owner.swap_pending) {
                return Err(Report::new(BranchOwnershipError::Unavailable));
            }
        } else {
            self.request_table_confirmation(&service).await?;
        }
        Ok(AnnouncedTable { table })
    }

    /// Takes the partitions of `parametrizer` out of its retired transition on this node, where
    /// `kept` are the partitions the retired schedule still holds.
    ///
    /// The leader retires a transition only once no partition holds a key outside its place, so a
    /// kept owner has nothing left to give or to take. It goes on with its registry, table and
    /// maintenance as an owner that never was in one. A partition only the previous count had
    /// leaves the installed services, and answers the nodes that have yet to retire the transition
    /// until the cluster activates the revision.
    ///
    /// A key can be waiting for the planned move of a partition that may hold it. It asks again once
    /// the owners kept here left the transition, because its own partition then needs no other one.
    ///
    /// Repeating a retirement changes nothing: a kept owner has no transition left to end, a dropped
    /// partition is no longer installed, and a table whose partition left the transition needs no
    /// further answer.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a parametrizer's partition transition retires once per partition epoch"
        )
    )]
    pub(in crate::runtime) async fn retire_partition_owner_transitions(
        &self,
        domain: &DomainName,
        parametrizer: &NodeRef,
        kept: &BTreeSet<Unit>,
    ) {
        let entity = parametrizer.in_domain(domain);
        let mut installed = BTreeMap::new();
        for (key, service) in self.inner.parametrizer_partitions.all().iter() {
            if key.entity == entity {
                installed.insert(key.unit, service.clone());
            }
        }
        // Whoever looks for a branch from now on goes by its own partition's table alone. This node
        // can know of the branch from another partition's view only: from its note, or because it
        // missed how the branch left. The branch is in its own partition's table by now, so that
        // table's owner tells of it, and nobody lists branches before that.
        for service in installed.values() {
            nervix_primitives::task::consume_budget().await;
            if service.view.load().takes_part_in_change() {
                service.need_answer();
            }
        }
        let mut left_transition = false;
        for (unit, service) in installed {
            nervix_primitives::task::consume_budget().await;
            service.leave_transition();
            if !kept.contains(&unit) {
                self.set_partition_service_aside(&partition_key(&service.subject));
                continue;
            }
            if let Some(owner) = service.owner.lock().await.as_mut()
                && owner.transition.take().is_some()
            {
                owner.unpin_settled();
                // The checkpoints of its registry named the transition.
                owner.renew_registry();
                left_transition = true;
            }
        }
        if left_transition {
            self.announce_partition_services();
        }
    }

    /// Moves an installed partition's service to the ones that only answer nodes still running the
    /// revision before. It is found in one place or the other throughout.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a partition's service is set aside once, by the revision that no longer \
                      schedules it"
        )
    )]
    pub(super) fn set_partition_service_aside(&self, partition: &DomainNodeUnitRef) {
        let Some(service) = self.inner.parametrizer_partitions.get(partition) else {
            return;
        };
        // Its followers on this node end with the revision; waking them lets each notice that its
        // partition unit no longer runs here.
        service.supersede();
        self.inner
            .previous_parametrizer_partitions
            .insert((partition.clone(), service.subject.epoch), service);
        self.withdraw_partition_service(partition);
    }

    /// Whether the partition `claim` asks is owned here and already left the transition of the
    /// claimant's epoch, so that it holds nothing for the claimant. Nodes retire a transition one
    /// after another, and a claimant still in it goes on asking.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a claimant asks a partition that already retired their transition"
        )
    )]
    pub(in crate::runtime) async fn partition_owner_left_transition(
        &self,
        claim: &PartitionClaimSubject,
    ) -> bool {
        let Some(partition) = claim.held_partition() else {
            return false;
        };
        let Ok(service) = self.branch_partition_service(&partition) else {
            return false;
        };
        let owner = service.owner.lock().await;
        owner
            .as_ref()
            .is_some_and(|owner| owner.transition.is_none())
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
    pub(super) async fn admit_released_branch(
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
                    owner.subject.unit,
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
    pub(super) async fn settle_claim_step(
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
        let published = service
            .publish_table(owner, change, &self.former_views(service), self)
            .await;
        if let Some(change) = change {
            self.end_witnessed_departures(service, change);
        }
        published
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
    pub(in crate::runtime) async fn answer_parametrizer_partition_claim(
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
                PartitionClaimStep::Forget(_) => PartitionTransitionAnswer::Forgotten,
            });
        };
        if transition.unit.epoch != subject.epoch || !owner.may_give(&key, subject.claimant) {
            return Err(RemoteOperationFailure::not_ready(failure_subject));
        }
        match step {
            PartitionClaimStep::Release => {
                // A cut that asked for its instant may have read the claimant's partition before the
                // claimant took the branch over, so it must still find the branch here.
                let _backup_publication = self.backup_publication_after_cuts(&subject.domain).await;
                // A branch that was given away counts in its new partition, and here no more.
                let counted = !owner.gave_away(&key);
                let (outcome, change) = owner.release(&key, subject.claimant);
                if counted && change.is_some() {
                    self.observe_owned_branch_removed(
                        &subject.domain,
                        &partition.parametrizer,
                        &key,
                        None,
                    );
                }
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
            PartitionClaimStep::Forget(confirmation) => {
                let forgotten = self.forget_moved_key(&service, owner, &key).await?;
                drop(installed);
                if confirmation == nervix_interconnect::PartitionForgetConfirmation::Replicated {
                    self.confirm_parametrizer_forget(&service, forgotten)
                        .await?;
                }
                Ok(PartitionTransitionAnswer::Forgotten)
            }
        }
    }
}
