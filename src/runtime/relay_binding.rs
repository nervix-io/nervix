//! Finding a branch's part of a relay on this node.
//!
//! Layer: data plane.
//!
//! - **Owns.** The way from a branch key and one lifetime of the branch to the branch's part of one
//!   relay unit, and back out of the branch when nothing uses the part any more.
//! - **Depends on.** The parametrizer partition's service on this node, whose view holds the
//!   containers of its branches.
//! - **Must not know.** What a part holds, who sends into it or reads it, or when a branch ends.
//!
//! Whoever sends into a branch binds once and keeps its use of the part. A delivery from another
//! node names the branch and binds once for the whole delivery. Both reach the partition's service
//! through the handle kept here, never through the node's map of services.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a delivery from another node binds to its branch's part once"
    )
)]

use nervix_primitives::sync::atomic::fence;

use super::{
    parametrizer_partition::{BranchStanding, ParametrizerPartitionService, Superseded},
    relay_part::{PartBranch, PartUse, RelayEnd, RelayPart},
    relay_unit::RelayUnit,
    *,
};

/// The branches of one relay unit on this node: those the parametrizer partition of the same unit
/// holds.
pub(super) struct UnitBranches {
    owner: BranchesOwner,
    unit: Unit,
    /// The partition's service, kept from the first binding. A service that was replaced says so,
    /// and the next binding finds the one that replaced it.
    followed: ArcSwapOption<Arc<ParametrizerPartitionService>>,
}

/// Which parametrizer decides the branches of a relay, and the graph node that names the relay's
/// parts in them.
#[derive(Clone)]
pub(super) struct BranchesOwner(Arc<BranchesOwnerInner>);

struct BranchesOwnerInner {
    /// Weak, because the node's state holds the relay.
    runtime: WeakRuntime,
    domain: DomainName,
    parametrizer: ParametrizerName,
    relay: NodeRef,
}

impl BranchesOwner {
    pub(super) fn new(
        runtime: &Runtime,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        relay: &RelayName,
    ) -> Self {
        Self(Arc::new(BranchesOwnerInner {
            runtime: runtime.downgrade(),
            domain: domain.clone(),
            parametrizer: parametrizer.clone(),
            relay: NodeRef::new(ModelKind::Relay, ModelName::from(relay)),
        }))
    }

    pub(super) fn parametrizer(&self) -> &ParametrizerName {
        &self.0.parametrizer
    }

    /// The branches of `unit`, one of the partitions of the parametrizer.
    pub(super) fn branches_of(&self, unit: Unit) -> UnitBranches {
        UnitBranches {
            owner: self.clone(),
            unit,
            followed: ArcSwapOption::empty(),
        }
    }
}

impl std::fmt::Debug for BranchesOwner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BranchesOwner")
            .field("domain", &self.0.domain)
            .field("parametrizer", &self.0.parametrizer)
            .field("relay", &self.0.relay)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for UnitBranches {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnitBranches")
            .field("owner", &self.owner)
            .field("unit", &self.unit)
            .finish_non_exhaustive()
    }
}

impl UnitBranches {
    /// The installed service of the partition, or nothing while the partition is not installed
    /// here.
    fn partition(&self) -> Option<Arc<ParametrizerPartitionService>> {
        if let Some(followed) = self.followed.load().as_deref()
            && !followed.is_superseded()
        {
            return Some(followed.clone());
        }
        let owner = &self.owner.0;
        let service = owner.runtime.upgrade()?.installed_branch_partition(
            &owner.domain,
            &owner.parametrizer,
            self.unit,
        )?;
        self.followed.store(Some(StdArc::new(service.clone())));
        Some(service)
    }

    /// Uses the part of `unit` that belongs to the branch `key` in its lifetime `incarnation`, and
    /// makes the part when it does not exist here yet.
    pub(super) fn bind(
        &self,
        unit: &Arc<RelayUnit>,
        key: &BranchKey,
        incarnation: u64,
    ) -> Result<PartUse, RelayRefusal> {
        let relay = &self.owner.0.relay;
        let make = |earlier: Option<RelayPart>, standing| {
            let branch = PartBranch {
                key: key.clone(),
                fingerprint: key.fingerprint(),
                incarnation,
            };
            // A part another relay of this name left behind has nothing to send before this one.
            let earlier = earlier.filter(|earlier| Arc::ptr_eq(earlier.unit(), unit));
            RelayPart::of_branch(unit.clone(), branch, standing, earlier)
        };
        loop {
            if unit.relay().is_dropped() {
                return Ok(Self::use_ended_part(make(None, BranchStanding::Ended)));
            }
            let Some(partition) = self.partition() else {
                return Err(RelayRefusal::Branch);
            };
            let made = std::cell::Cell::new(false);
            let bound = partition.bind_relay_part(relay, key, incarnation, |earlier, standing| {
                made.set(true);
                make(earlier, standing)
            });
            let used = match bound {
                Ok(used) => used,
                // The service was replaced after it was read here. The one that replaced it is
                // installed before the replaced one says so.
                Err(Superseded) => continue,
            };
            if !Arc::ptr_eq(used.part().unit(), unit) {
                // A drop removed the relay this part belongs to, and one of the same name was
                // created since. The drop answers what the part held.
                partition.release_relay_part(key, relay, used.part());
                continue;
            }
            if made.get() {
                // A capacity change and a drop say so first and then go over the parts. One that
                // did not find this part yet is read here.
                fence(Ordering::SeqCst);
                used.part().adopt_capacity();
                if unit.relay().is_dropped() {
                    partition.release_relay_part(key, relay, used.part());
                    used.part().end(RelayEnd::Dropped);
                }
            }
            return Ok(used);
        }
    }

    /// A part of a dropped relay, for a sender or a delivery that comes after the drop. It never
    /// enters its branch, where a relay created again under the same name may have a part by now.
    fn use_ended_part(part: RelayPart) -> PartUse {
        part.end(RelayEnd::Dropped);
        part.begin_use()
            .assured("a part made here has not been in its branch, so it cannot have left it")
    }

    /// Goes over the parts of `unit` on this node.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a graph change goes over the parts of one relay unit once"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "a graph change goes over the parts of one relay unit")
    )]
    pub(super) fn visit_parts(&self, unit: &Arc<RelayUnit>, visit: impl Fn(&RelayPart)) {
        let Some(partition) = self.partition() else {
            return;
        };
        partition.visit_relay_parts(&self.owner.0.relay, |part| {
            if Arc::ptr_eq(part.unit(), unit) {
                visit(part);
            }
        });
    }

    /// Ends the parts of `unit` on this node as `end` says, and takes them out of their branches. A
    /// stop of the whole domain ended them with the partition, which is gone by then.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "a relay that ends settles its parts once")
    )]
    pub(super) fn end_parts(&self, unit: &Arc<RelayUnit>, end: RelayEnd) {
        if let Some(partition) = self.partition() {
            let relay = &self.owner.0.relay;
            partition.visit_relay_parts(relay, |part| {
                if !Arc::ptr_eq(part.unit(), unit) {
                    return;
                }
                part.end(end);
                if let Some(key) = part.key() {
                    partition.release_relay_part(key, relay, part);
                }
            });
        }
        // The service holds the branches, their containers the parts, and the parts this unit, so
        // the unit must not keep the service beyond its execution.
        self.followed.store(None);
    }

    /// Reads the partition's table again from its owner when nothing on this node says what became
    /// of `key`'s lifetime `incarnation`. A read that fails leaves the lifetime unknown, and its
    /// part then goes with its last use.
    pub(super) async fn learn_lifetime(&self, key: &BranchKey, incarnation: u64) {
        let Some(partition) = self.partition() else {
            return;
        };
        if partition.knows_lifetime(key, incarnation) {
            return;
        }
        let owner = &self.owner.0;
        let Some(runtime) = owner.runtime.upgrade() else {
            return;
        };
        if let Err(error) = runtime
            .refresh_branch_partition_view(&owner.domain, &owner.parametrizer, key)
            .await
        {
            debug!(
                domain = owner.domain.as_str(),
                parametrizer = owner.parametrizer.as_str(),
                error = %format_args!("{error:#}"),
                "could not read the table of a branch another node delivered for"
            );
        }
    }

    /// The incarnation of `key`'s branch that a sender on this node may bind to, or nothing when the
    /// partition holds no such branch.
    pub(super) fn held_incarnation(&self, key: &BranchKey) -> Option<u64> {
        let partition = self.partition()?;
        let view = partition.view.load();
        Some(view.entry(key)?.incarnation)
    }

    /// Takes `part`, which nothing uses any more, out of the branch `key`.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a removed branch gives up its part once, when nothing uses it any more"
        )
    )]
    pub(super) fn release(&self, key: &BranchKey, part: &RelayPart) {
        let Some(partition) = self.partition() else {
            return;
        };
        partition.release_relay_part(key, &self.owner.0.relay, part);
    }

    /// The branches of a partition a test installed by itself.
    #[cfg(test)]
    pub(super) fn follow_for_test(&self, partition: &Arc<ParametrizerPartitionService>) {
        self.followed.store(Some(StdArc::new(partition.clone())));
    }
}
