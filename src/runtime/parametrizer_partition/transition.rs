//! What a partition owner keeps only while its parametrizer's partition count changes.
//!
//! Layer: data plane.
//!
//! - **Owns.** An owner's part in one partition transition, as one value that ends as a whole: where
//!   both counts place a key, the keys the owner holds outside their partition and publishes for
//!   claimants, whether they may leave once they are idle, and whether it took over every key its
//!   claim catalog named. How the partition services of a node leave a retired transition, and
//!   whether an owner left the one a claimant still asks it about. Which partition of the current
//!   count has a key in use, for a unit that holds the key's state elsewhere, and whether every
//!   node knows that.
//! - **Depends on.** The installed partition services and the tables they show, the question to a
//!   partition's owner, the transition a unit's plan carries and the holdings a unit publishes.
//! - **Must not know.** How the leader finds a transition settled, how a claimed key's lifetime moves
//!   between partitions, or Plexus text.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::collections::BTreeMap;

use super::*;

/// An owner's part in its parametrizer's partition transition. Every field serves only the
/// transition, so they begin together and end together.
pub(super) struct OwnerTransition {
    pub(super) unit: UnitPartitionTransition,
    holdings: HoldingsTracker,
    /// Whether this owner took over every key its claim catalog named, or has no catalog to read.
    pub(super) catalog_done: bool,
    /// When this owner first scanned for idle branches in the transition.
    first_scan: Option<Timestamp>,
    /// Whether a claimant took a key over from this partition since its last expiry scan.
    gave_since_scan: bool,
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
    /// the branches in `registry` it holds outside their partition.
    pub(super) fn begin(
        runtime: &Runtime,
        subject: &BranchPartitionSubject,
        unit: UnitPartitionTransition,
        registry: &BranchRegistry<BranchKey, BranchWasmStates>,
    ) -> Self {
        let holdings = HoldingsTracker::begin(
            runtime,
            partition_key(subject),
            &unit,
            registry.branches().map(|(key, _)| Some(key.clone())),
        );
        // A partition only the previous count has takes over no key. An inherited key is taken
        // over once its producer shows where it lies, since no catalog can name its partition.
        let catalog_done = !unit.is_current_unit() || unit.needs_key_lookup();
        Self {
            unit,
            holdings,
            catalog_done,
            first_scan: None,
            gave_since_scan: false,
        }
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

    /// Withdraws every published key `registry` no longer holds.
    pub(super) fn withdraw_removed(
        &mut self,
        registry: &BranchRegistry<BranchKey, BranchWasmStates>,
    ) {
        if self.holdings.retain(|key| registry.contains_key(key)) {
            self.holdings.publish(0, 0);
        }
    }
}

impl Runtime {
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
            let subject = BranchPartitionSubject {
                domain: domain.clone(),
                parametrizer: transition.parametrizer.clone(),
                unit,
                epoch: transition.epoch,
            };
            let Ok(service) = self.branch_partition_service(&subject) else {
                continue;
            };
            let view = service.view.load();
            if view.owner.as_ref() != Some(&service.scheduled_owner) {
                continue;
            }
            let (Some(stored), Some(entry)) = (view.listed_key(key), view.entry(key)) else {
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
        let service = self.branch_partition_service(&BranchPartitionSubject {
            domain: domain.clone(),
            parametrizer: transition.parametrizer.clone(),
            unit,
            epoch: transition.epoch,
        })?;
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
            if !kept.contains(&unit) {
                self.set_partition_service_aside(&partition_key(&service.subject));
                continue;
            }
            if let Some(owner) = service.owner.lock().await.as_mut()
                && owner.transition.take().is_some()
            {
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
}
