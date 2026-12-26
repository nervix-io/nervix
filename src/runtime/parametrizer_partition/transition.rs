//! What a partition owner keeps only while its parametrizer's partition count changes.
//!
//! Layer: data plane.
//!
//! - **Owns.** An owner's part in one partition transition, as one value that ends as a whole: where
//!   both counts place a key, the keys the owner holds outside their partition and publishes for
//!   claimants, whether they may leave once they are idle, whether it settled every key its claim
//!   catalog named, and which nodes may keep state of the keys it takes over. Which of the branches
//!   in its registry live in another partition by now, and which of them another one may still have,
//!   also as far as an earlier owner took part in that. How the partition services of a node leave a
//!   retired transition, and whether an owner left the one a claimant still asks it about. Which
//!   partition of the current count has a key in use, for a unit that holds the key's state
//!   elsewhere, and whether every node knows that.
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

use super::{confirmation::OwnersWord, *};
use crate::runtime::partition_claims::CatalogedKey;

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
    /// How far this owner is with the claim catalog of each partition that may hold a key for it.
    ///
    /// A partition only the previous count has takes over no key, and reads none. An inherited key
    /// is taken over once its producer shows where it lies, since no catalog can name its partition.
    catalogs: BTreeMap<Unit, ClaimCatalog>,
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

/// A key that a partition's table names, and the unit it belongs to.
pub(in crate::runtime) struct KeyInUse {
    pub(in crate::runtime) unit: Unit,
    pub(in crate::runtime) key: BranchKey,
    /// The lifetime the table names the key in.
    incarnation: u64,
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
    pub(super) fn begin(
        runtime: &Runtime,
        subject: &BranchPartitionSubject,
        unit: UnitPartitionTransition,
        keepers: Arc<BranchStateKeepers>,
        registry: &BranchRegistry<BranchKey, ()>,
    ) -> Self {
        let holdings = HoldingsTracker::begin(
            runtime,
            partition_key(subject),
            &unit,
            registry.branches().map(|(key, _)| Some(key.clone())),
        );
        let mut catalogs = BTreeMap::new();
        if unit.is_current_unit() && !unit.needs_key_lookup() {
            for holder in unit.catalog_peers() {
                catalogs.insert(holder, ClaimCatalog::Unread);
            }
        }
        Self {
            unit,
            keepers,
            holdings,
            catalogs,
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

    #[cfg(test)]
    pub(super) fn has_finished_catalogs(&self) -> bool {
        self.catalogs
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

    /// Input of the current epoch reached this partition with `key`. A key held since before the
    /// change therefore stays here, and is no longer pending.
    pub(super) fn confirm(&mut self, key: &BranchKey) {
        let key = Some(key.clone());
        if self.holdings.needs_confirmation(&key) {
            self.holdings.confirmed_here(&key);
            self.holdings.publish(0, 0);
        }
    }

    /// Notes that a claimant takes a key over from this partition.
    pub(super) fn gave_one(&mut self) {
        self.gave_since_scan = true;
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

    /// Counts one key this owner took over from another partition.
    pub(super) fn claimed_one(&mut self) {
        self.holdings.claimed_one();
        self.holdings.publish(0, 0);
    }

    /// Withdraws `keys`, whose branches left the partition, from what it publishes as held outside
    /// their place.
    pub(super) fn withdraw(&mut self, keys: &[BranchKey]) {
        if self.holdings.withdraw(keys) {
            self.holdings.publish(0, 0);
        }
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
            Some(_) | None => self.table.is_draining(key),
        }
    }

    /// Whether the partition the branch of `key` was taken over from has yet to forget it, or may
    /// have to, as far as this owner knows. The branch's entry is all that remembers to ask, so the
    /// branch neither expires nor makes room for another one until then. Nothing has to be asked any
    /// more once the transition retired.
    fn owes_forget(&self, key: &BranchKey) -> bool {
        let Some(transition) = &self.transition else {
            return false;
        };
        self.table.awaits_forget(key)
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

    /// Withdraws the mark that `holder` has yet to forget the branch of `key`. So a branch that was
    /// due can leave now.
    pub(super) fn confirm_forgotten(&mut self, key: &BranchKey, holder: Unit) {
        self.table.confirm_forgotten(key, holder);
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

    /// Notes that the partition whose catalog names `cataloged` has yet to forget the key, if this
    /// owner has the key already, and returns whether it has. An owner that starts again during the
    /// change knows of no forget it owes until then.
    pub(super) fn note_former_holder(&mut self, cataloged: &CatalogedKey) -> bool {
        let Some(held) = self.table.branches.get_mut(&cataloged.key) else {
            return false;
        };
        held.pending_forget = Some(cataloged.holder);
        true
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

    /// The partition of the current count whose table names `key`, with the key as that table keeps
    /// it, for a unit that holds the key's state outside its partition.
    ///
    /// Under an inherited count the key keeps the origin it was last seen with, and only an origin
    /// of the current epoch says where it belongs now. A table this node does not know, and a
    /// branch that drains, name nothing.
    pub(in crate::runtime) fn partition_using_key(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
    ) -> Option<KeyInUse> {
        let inherited = transition.current.is_inherited();
        let units = if inherited {
            transition.current.units()
        } else {
            vec![transition.current.unit_of(&Some(key.clone())).ok()?]
        };
        for unit in units {
            let subject = transition.partition_of(domain, unit);
            let Ok(service) = self.branch_partition_service(&subject) else {
                continue;
            };
            let view = service.view.load();
            if view.owner.as_ref() != Some(&service.scheduled_owner) {
                continue;
            }
            let Some((stored, entry)) = view.branches.get_key_value(key) else {
                continue;
            };
            if entry.draining {
                continue;
            }
            let current = match stored.inherited_origin() {
                Some(origin) => origin.epoch == transition.epoch,
                None => !inherited,
            };
            if current {
                return Some(KeyInUse {
                    unit,
                    key: stored.clone(),
                    incarnation: entry.incarnation,
                });
            }
        }
        None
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
            // A round keeps the owner locked until it ends.
            let owner = self.installed_partition_owner(&service).await;
            if owner.is_none() {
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
    /// Repeating a retirement changes nothing: a kept owner has no transition left to end, and a
    /// dropped partition is no longer installed.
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
        for service in &self.inner.parametrizer_partitions {
            if service.key().entity == entity {
                installed.insert(service.key().unit, service.value().clone());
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
        let installed = self
            .inner
            .parametrizer_partitions
            .get(partition)
            .map(|service| service.value().clone());
        let Some(service) = installed else {
            return;
        };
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
}
