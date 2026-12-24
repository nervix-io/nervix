//! What a partition owner keeps only while its parametrizer's partition count changes.
//!
//! Layer: data plane.
//!
//! - **Owns.** An owner's part in one partition transition, as one value that ends as a whole: where
//!   both counts place a key, the keys the owner holds outside their partition and publishes for
//!   claimants, whether they may leave once they are idle, whether it settled every key its claim
//!   catalog named, and which nodes may keep state of the keys it takes over. How the partition
//!   services of a node leave a retired transition, and whether an owner left the one a claimant
//!   still asks it about.
//! - **Depends on.** The installed partition services, the transition a unit's plan carries, the
//!   nodes an execution revision runs each unit on and the holdings a unit publishes.
//! - **Must not know.** How the leader finds a transition settled, how a claimed key's lifetime moves
//!   between partitions, or Plexus text.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::collections::BTreeMap;

use super::*;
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
    /// Whether this owner took over every key its claim catalog named, and noted for each one it
    /// already had that the other partition has yet to forget it. Also where it has no catalog to
    /// read.
    pub(super) catalog_done: bool,
    /// When this owner first scanned for idle branches in the transition.
    first_scan: Option<Timestamp>,
    /// Whether a claimant took a key over from this partition since its last expiry scan.
    gave_since_scan: bool,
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
        // A partition only the previous count has takes over no key. An inherited key is taken
        // over once its producer shows where it lies, since no catalog names its partition before
        // that. An owner that starts again may have taken such keys over already, and only the
        // catalogs still say which partitions have yet to forget them.
        let catalog_done = !unit.is_current_unit()
            || (unit.needs_key_lookup() && !Self::may_have_taken_over(&unit, registry));
        Self {
            unit,
            keepers,
            holdings,
            catalog_done,
            first_scan: None,
            gave_since_scan: false,
        }
    }

    /// Whether a record of the epoch of `unit` may have brought one of the keys in `registry`. An
    /// inherited key that has been there for longer names an earlier epoch as its origin.
    fn may_have_taken_over(
        unit: &UnitPartitionTransition,
        registry: &BranchRegistry<BranchKey, ()>,
    ) -> bool {
        for (key, _) in registry.branches() {
            let Some(origin) = key.inherited_origin() else {
                return true;
            };
            if origin.epoch == unit.epoch {
                return true;
            }
        }
        false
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

    /// Input of the current epoch reached this partition with `key`. A key held since before the
    /// change therefore stays here, and is no longer pending.
    pub(super) fn confirm(&mut self, key: &BranchKey) {
        let key = Some(key.clone());
        if self.holdings.needs_confirmation(&key) {
            self.holdings.confirmed_here(&key);
            self.holdings.publish(0, 0);
        }
    }

    /// Notes that the partition `key` belongs to now takes it over from this one. From now on this
    /// partition's catalog names an inherited key for that partition too, so that its owner finds
    /// the key there if it starts again before the key was forgotten here.
    pub(super) fn gave(&mut self, key: &BranchKey) {
        self.gave_since_scan = true;
        let Ok(claimant) = self.unit.current.unit_of(&Some(key.clone())) else {
            return;
        };
        if self.holdings.gave_to(key, claimant) {
            self.holdings.publish(0, 0);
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

    /// Counts one key this owner took over from another partition.
    pub(super) fn claimed_one(&mut self) {
        self.holdings.claimed_one();
        self.holdings.publish(0, 0);
    }

    /// Withdraws every published key `registry` no longer holds.
    pub(super) fn withdraw_removed(&mut self, registry: &BranchRegistry<BranchKey, ()>) {
        if self.holdings.retain(|key| registry.contains_key(key)) {
            self.holdings.publish(0, 0);
        }
    }
}

impl ParametrizerPartition {
    /// Notes that the partition whose catalog names `cataloged` has yet to forget the key, if this
    /// owner has the key already. An owner that starts again during the change knows of no forget it
    /// owes until then.
    ///
    /// Returns the key as this owner has it. For an inherited key that names the external partition
    /// its records come from now, and a request about the key has to name it too.
    pub(super) fn note_former_holder(&mut self, cataloged: &CatalogedKey) -> Option<BranchKey> {
        let held = self.registry.stored_key(&cataloged.key)?.clone();
        self.table
            .branches
            .get_mut(&held)
            .verified("every branch in the registry has one published table entry")
            .pending_forget = Some(cataloged.holder);
        Some(held)
    }
}

impl Runtime {
    /// Takes the partitions of `parametrizer` out of its retired transition on this node, where
    /// `kept` are the partitions the retired schedule still holds.
    ///
    /// The leader retires a transition only once no partition holds a key outside its place, so a
    /// kept owner has nothing left to give or to take. It goes on with its registry, table and
    /// maintenance as an owner that never was in one. A partition only the previous count had
    /// leaves the installed services, and answers the nodes that have yet to retire the transition
    /// until the cluster activates the revision.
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
        for (unit, service) in installed {
            nervix_primitives::task::consume_budget().await;
            if !kept.contains(&unit) {
                self.set_partition_service_aside(&partition_key(&service.subject));
                continue;
            }
            if let Some(owner) = service.owner.lock().await.as_mut() {
                owner.transition = None;
            }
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
        self.inner.parametrizer_partitions.remove(partition);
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
        if claim.entity.kind != ModelKind::Parametrizer {
            return false;
        }
        let partition = BranchPartitionSubject {
            domain: claim.domain.clone(),
            parametrizer: ParametrizerName::from(&claim.entity.identifier),
            unit: claim.holder,
            epoch: claim.epoch,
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
