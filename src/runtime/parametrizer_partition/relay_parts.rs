//! The relays' parts in the branches of one parametrizer partition.
//!
//! Layer: data plane.
//!
//! - **Owns.** How a relay's part enters its branch on this node and leaves it, and going over the
//!   parts one relay has in the partition's branches.
//! - **Depends on.** The partition's view on this node and the container each branch has in it.
//! - **Must not know.** What a relay's part holds, who sends into it or reads it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use meticulous::OptionExt as _;
use nervix_models::NodeRef;

use super::{
    BranchKey, BranchParts, BranchStanding, BranchTableView, ParametrizerPartitionService,
};
use crate::runtime::relay_part::{PartUse, RelayEnd, RelayPart};

/// A newer service of the same partition unit took this one's place, so a binding resolves that
/// one and asks it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct Superseded;

impl ParametrizerPartitionService {
    /// Use `relay`'s part of `key`'s branch in the lifetime `incarnation`, making the part when it
    /// does not exist on this node yet. `create` gets the part of the lifetime before it, what is
    /// known about the branch, and the decision sequence of that standing, and returns the new
    /// part with its initial use so binding never locks the new part's contents under the
    /// partition's or branch's locks.
    ///
    /// A lifetime that nothing here holds and the table does not name has ended as far as this node
    /// knows, so its part goes with its last use. A decision that names it later keeps the part.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a binding resolves its branch's part once, and an entry leaves the view \
                      only while no part can enter its container",
            key = "one partition unit's service on this node",
            bound = "one synchronous binding at a time; the guard never crosses an await"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "one binding's synchronous creation of the relay's part")
    )]
    pub(in crate::runtime) fn bind_relay_part(
        &self,
        relay: &NodeRef,
        key: &BranchKey,
        incarnation: u64,
        create: impl FnOnce(Option<RelayPart>, BranchStanding, u64) -> (RelayPart, PartUse),
    ) -> Result<PartUse, Superseded> {
        // A part that is there and in use stays there, whichever service holds its container.
        if let Some(parts) = self.view.load().branches.parts(key)
            && let Some(lifetime) = parts.lifetime(incarnation)
            && let Some(part) = lifetime.relay_part(relay)
            && let Some(used) = part.begin_use()
        {
            return Ok(used);
        }
        let mut create = Some(create);
        let mut retired: Option<RelayPart> = None;
        loop {
            let existing = {
                let _updating = self.view_updates.hold();
                if self.is_superseded() {
                    return Err(Superseded);
                }
                let known = self
                    .view
                    .load()
                    .branches
                    .parts(key)
                    .and_then(|parts| parts.lifetime(incarnation));
                let parts = match known {
                    Some(parts) => parts,
                    None => {
                        let Some(parts) = self.hold_under_lock(key, incarnation) else {
                            let create = create
                                .take()
                                .assured("a newly created relay part is created at most once");
                            let (part, used) = create(None, BranchStanding::Ended, 0);
                            drop(part);
                            return Ok(used);
                        };
                        // The container is new, so it has no relay part to tell.
                        parts.follow_at(BranchStanding::Ended, 0);
                        parts
                    }
                };
                let earlier = parts
                    .earlier_holding(relay)
                    .and_then(|earlier| earlier.relay_part(relay));
                match parts.install_or_existing_relay_part(
                    relay,
                    retired.as_ref(),
                    |standing, standing_sequence| {
                        let create = create
                            .take()
                            .assured("a newly installed relay part is created at most once");
                        create(earlier, standing, standing_sequence)
                    },
                ) {
                    Ok(used) => return Ok(used),
                    Err(existing) => existing,
                }
            };
            if let Some(used) = existing.begin_use() {
                return Ok(used);
            }
            retired = Some(existing);
        }
    }

    /// The lifetime of `key`'s branch this node knows of: the one the owner decided on, or without
    /// one the last lifetime something here still belongs to.
    pub(in crate::runtime) fn known_lifetime(&self, key: &BranchKey) -> Option<u64> {
        let view = self.view.load();
        if let Some(decision) = view.entry(key) {
            return Some(decision.incarnation);
        }
        Some(view.branches.parts(key)?.incarnation())
    }

    /// Whether this node's view answers what became of `key`'s lifetime `incarnation`: it holds that
    /// lifetime, or the owner decided on it or a later one.
    pub(in crate::runtime) fn knows_lifetime(&self, key: &BranchKey, incarnation: u64) -> bool {
        let view = self.view.load();
        if let Some(decision) = view.entry(key)
            && decision.incarnation >= incarnation
        {
            return true;
        }
        view.branches
            .parts(key)
            .is_some_and(|parts| parts.lifetime(incarnation).is_some())
    }

    /// Take `part`, which nothing uses any more, out of `key`'s branch, and the branch's entry out
    /// of the view when that was the last part of a removed branch.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "an entry leaves the view only while no part can enter its container",
            key = "one partition unit's service on this node",
            bound = "one synchronous change of the view at a time; the guard never crosses an \
                     await"
        )
    )]
    pub(in crate::runtime) fn release_relay_part(
        &self,
        key: &BranchKey,
        relay: &NodeRef,
        part: &RelayPart,
    ) {
        {
            let _updating = self.view_updates.hold();
            let Some(parts) = self.view.load().branches.parts(key) else {
                return;
            };
            parts.take_relay_part(relay, part);
        }
        self.release_removed(key);
    }

    /// Go over the parts `relay` has in the partition's branches on this node, those of earlier
    /// lifetimes included. No lock is held while `visit` runs.
    ///
    /// Whoever changes something all of them follow changes it first and then goes over them. A part
    /// that enters its branch meanwhile may be missed, so whoever made it reads the change once the
    /// part is there. Both take the structure's lock in between: a part that entered before is found
    /// here, and one that enters afterwards reads the change. A service that another one replaced
    /// refuses, because parts enter through its successor by then.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a graph change, a capacity change or a drop goes over one relay's parts once"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "a graph change goes over the parts of one relay unit")
    )]
    pub(in crate::runtime) fn visit_relay_parts(
        &self,
        relay: &NodeRef,
        mut visit: impl FnMut(&RelayPart),
    ) -> Result<(), Superseded> {
        let view = {
            let _updating = self.view_updates.hold();
            if self.is_superseded() {
                return Err(Superseded);
            }
            self.view.load_full()
        };
        Self::visit_lifetimes(&view, |parts| {
            if let Some(part) = parts.relay_part(relay) {
                visit(&part);
            }
        });
        Ok(())
    }

    /// End every relay part of the partition's branches here, because the domain's execution stops.
    /// No part enters a branch afterwards, so whoever still binds finds the partition gone.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a domain stop ends the relay parts of its branches once"
        )
    )]
    pub(super) fn stop_relay_parts(&self) {
        let view = {
            let _updating = self.view_updates.hold();
            self.supersede();
            self.view.load_full()
        };
        Self::visit_lifetimes(&view, |parts| parts.end_relay_parts(RelayEnd::Stopped));
    }

    /// Go over the containers of every branch in the view, each lifetime's of a branch in turn.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "a graph change goes over the branches of one partition unit")
    )]
    fn visit_lifetimes(view: &BranchTableView, mut visit: impl FnMut(&BranchParts)) {
        for root in view.branches.held_parts() {
            let mut current = Some(root.clone());
            while let Some(parts) = current {
                visit(&parts);
                current = parts.earlier();
            }
        }
    }
}
