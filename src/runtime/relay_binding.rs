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

use nervix_primitives::sync::blocking;

use super::{
    parametrizer_partition::{ParametrizerPartitionService, Superseded},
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
    /// The part for the batches of branches this node knows nothing of any more, while something
    /// uses it.
    after_branches: blocking::Mutex<Option<RelayPart>>,
    /// Lock-free mirror of `after_branches` for bindings that run under a branch's lock.
    after_branches_view: ArcSwapOption<RelayPart>,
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

    pub(super) fn runtime(&self) -> Option<Runtime> {
        self.0.runtime.upgrade()
    }

    /// The branches of `unit`, one of the partitions of the parametrizer.
    pub(super) fn branches_of(&self, unit: Unit) -> UnitBranches {
        UnitBranches {
            owner: self.clone(),
            unit,
            followed: ArcSwapOption::empty(),
            after_branches: blocking::Mutex::new(None),
            after_branches_view: ArcSwapOption::empty(),
        }
    }
}

impl UnitBranches {
    pub(super) fn owner(&self) -> &BranchesOwner {
        &self.owner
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
    ///
    /// Without a lifetime the batch belongs to the one this node knows: the one the partition holds,
    /// or the last one for as long as something of it is still here. A key of which nothing is left
    /// has no branch to hold its part, so its batches share the unit's own.
    pub(super) fn bind(
        &self,
        unit: &Arc<RelayUnit>,
        key: &BranchKey,
        incarnation: Option<u64>,
    ) -> error_stack::Result<PartUse, RelayRefusal> {
        let relay = &self.owner.0.relay;
        loop {
            if unit.relay().is_dropped() {
                return Ok(Self::use_ended_part(RelayPart::after_branches(
                    unit.clone(),
                )));
            }
            let Some(partition) = self.partition() else {
                return Err(Report::new(RelayRefusal::Branch));
            };
            let incarnation = match incarnation {
                Some(incarnation) => incarnation,
                None => match partition.known_lifetime(key) {
                    Some(incarnation) => incarnation,
                    None => return Ok(self.bind_after_branches(unit)),
                },
            };
            let made = std::cell::Cell::new(false);
            let bound = partition.bind_relay_part(
                relay,
                key,
                incarnation,
                |earlier, standing, standing_sequence| {
                    made.set(true);
                    // A part another relay of this name left behind has nothing to send before this
                    // one. A batch of the key that came after its last lifetime does.
                    let earlier = match earlier {
                        Some(earlier) if Arc::ptr_eq(earlier.unit(), unit) => Some(earlier),
                        Some(_) | None => self.after_branches_part(),
                    };
                    let branch = PartBranch {
                        key: key.clone(),
                        fingerprint: key.fingerprint(),
                        #[cfg(test)]
                        incarnation,
                    };
                    RelayPart::of_branch_used(
                        unit.clone(),
                        branch,
                        standing,
                        standing_sequence,
                        earlier,
                    )
                },
            );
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
                used.part().adopt_capacity();
                if unit.relay().is_dropped() {
                    partition.release_relay_part(key, relay, used.part());
                    nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "a part created after a drop is ended once immediately",
                        used.part().end(RelayEnd::Dropped)
                    );
                }
            }
            return Ok(used);
        }
    }

    fn after_branches_part(&self) -> Option<RelayPart> {
        self.after_branches_view
            .load_full()
            .map(|part| (*part).clone())
    }

    /// Uses the part of `unit` for batches whose branch this node knows nothing of any more, and
    /// makes it when none of them is under way.
    ///
    /// A capacity change and a drop say so first and then go over the parts. They look for this one
    /// under the same lock, so either they find it or it is made after they said so.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the after-branches fallback part is resolved synchronously under one short \
                      lock",
            key = "one relay unit on this node",
            bound = "one synchronous check or creation of the single fallback part; no guard \
                     crosses an await"
        )
    )]
    fn bind_after_branches(&self, unit: &Arc<RelayUnit>) -> PartUse {
        let mut retired: Option<RelayPart> = None;
        loop {
            let existing = {
                let mut current = self.after_branches.lock();
                if let Some(part) = &*current
                    && retired.as_ref().is_none_or(|retired| !part.same(retired))
                {
                    part.clone()
                } else {
                    if unit.relay().is_dropped() {
                        drop(current);
                        return Self::use_ended_part(RelayPart::after_branches(unit.clone()));
                    }
                    let (part, used) = RelayPart::after_branches_used(unit.clone());
                    self.after_branches_view
                        .store(Some(StdArc::new(part.clone())));
                    *current = Some(part);
                    return used;
                }
            };
            if let Some(used) = existing.begin_use() {
                return used;
            }
            retired = Some(existing);
        }
    }

    /// Forgets `part`, which took batches of branches that were over, with its last use.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the after-branches fallback part is cleared synchronously when its last use \
                      ends",
            key = "one relay unit on this node",
            bound = "one synchronous compare-and-clear of the single fallback part; no guard \
                     crosses an await"
        )
    )]
    pub(super) fn release_after_branches(&self, part: &RelayPart) {
        let mut current = self.after_branches.lock();
        if let Some(kept) = &*current
            && kept.same(part)
        {
            *current = None;
            self.after_branches_view.store(None);
        }
    }

    /// A part of a dropped relay, for a sender or a delivery that comes after the drop. It belongs to
    /// no branch: a relay created again under the same name may have a part there by now.
    fn use_ended_part(part: RelayPart) -> PartUse {
        nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a part created after a drop is ended once immediately",
            part.end(RelayEnd::Dropped)
        );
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
    pub(super) fn visit_parts(&self, unit: &Arc<RelayUnit>, mut visit: impl FnMut(&RelayPart)) {
        let after_branches = self.after_branches.lock().clone();
        if let Some(part) = after_branches {
            visit(&part);
        }
        self.visit_branch_parts(unit, |_, part| visit(part));
    }

    /// Goes over the parts of `unit` that belong to a branch, with the partition's service that holds
    /// them.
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
    fn visit_branch_parts(
        &self,
        unit: &Arc<RelayUnit>,
        mut visit: impl FnMut(&ParametrizerPartitionService, &RelayPart),
    ) {
        while let Some(partition) = self.partition() {
            let visited = partition.visit_relay_parts(&self.owner.0.relay, |part| {
                if Arc::ptr_eq(part.unit(), unit) {
                    visit(&partition, part);
                }
            });
            match visited {
                Ok(()) => return,
                // The service was replaced after it was read here. The one that replaced it is
                // installed before the replaced one says so, and holds the parts by then.
                Err(Superseded) => {}
            }
        }
    }

    /// Ends the parts of `unit` on this node as `end` says, and takes them out of their branches. A
    /// stop of the whole domain ended them with the partition, which is gone by then.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "a relay that ends settles its parts once")
    )]
    pub(super) fn end_parts(&self, unit: &Arc<RelayUnit>, end: RelayEnd) {
        let after_branches = {
            let mut current = self.after_branches.lock();
            self.after_branches_view.store(None);
            current.take()
        };
        if let Some(part) = after_branches {
            part.end(end);
        }
        self.visit_branch_parts(unit, |partition, part| {
            part.end(end);
            if let Some(key) = part.key() {
                partition.release_relay_part(key, &self.owner.0.relay, part);
            }
        });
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
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "relay_binding_shuttle_tests.rs"]
mod shuttle_tests;
