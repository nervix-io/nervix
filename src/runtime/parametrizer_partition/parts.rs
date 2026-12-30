//! The parts one cluster node runs for one branch of a parametrizer partition.
//!
//! Layer: data plane.
//!
//! - **Owns.** One branch incarnation's parts on this node, one for each graph node that serves
//!   the partition here, and the earlier incarnations' parts of the same key that this node is
//!   still stopping or holding for a claimant.
//! - **Depends on.** The processor, generator and relay parts it holds.
//! - **Must not know.** Another branch, the partition's decisions, or how a part runs.
//!
//! A branch is the owner of everything that exists for its key. Its entry in the node's view of
//! the partition's table holds this container, so a unit reaches its branch's part only through
//! the partition. A processor's or generator's part is changed only by the unit of its graph node.
//! A relay has no unit of its own that works for a branch: whoever sends into the branch or reads
//! it here first installs the relay's part, and its senders, an entry point's routes among them,
//! and the relay's forwarders change it. The container's lock orders all of their short accesses
//! and is never held across an await.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use meticulous::OptionExt as _;
use nervix_models::NodeRef;
use nervix_primitives::sync::{Arc, CancellationToken, blocking};

use super::super::{
    generator::GeneratorBranchTaskState,
    processor_partition_moves::ProcessorBranchPart,
    relay_part::{PartUse, RelayEnd, RelayPart},
};

/// The parts one cluster node runs for one incarnation of one branch. Cloning shares the same
/// container; two handles are the same container when [`Self::same`] says so.
#[derive(Clone)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "the branch owns its parts; each graph node's unit changes only its own part, a \
                  relay's senders and forwarders resolve its part once, and the lock orders their \
                  accesses to the one container",
        key = "one branch incarnation on this node",
        bound = "one synchronous access by a unit serving the branch, or by one binding to a \
                 relay's part, at a time; the guard never crosses an await"
    )
)]
pub(in crate::runtime) struct BranchParts(Arc<BranchPartsInner>);

struct BranchPartsInner {
    incarnation: u64,
    held: blocking::Mutex<HeldParts>,
}

/// What the owner's table, as this node last read it, says about one lifetime of a branch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum BranchStanding {
    /// A unit here holds the lifetime, and no table named it yet: the unit restored or claimed it
    /// before the owner's decision reached this node.
    Undecided,
    /// The owner holds the branch in this lifetime.
    Held,
    /// The owner holds the branch, which takes in nothing new any more.
    Draining,
    /// The owner removed the branch, or holds its key in another lifetime. So does a lifetime
    /// stand that nothing on this node holds and no table names, until a decision names it.
    Ended,
}

impl BranchStanding {
    /// Whether the branch goes on, so that whatever reads it may still hold it back.
    pub(in crate::runtime) fn goes_on(self) -> bool {
        match self {
            Self::Undecided | Self::Held => true,
            Self::Draining | Self::Ended => false,
        }
    }
}

fn parts_map() -> ahash::HashMap<NodeRef, HeldNodePart> {
    #[cfg(any(feature = "shuttle", feature = "turmoil"))]
    {
        ahash::HashMap::with_hasher(ahash::RandomState::with_seeds(0, 0, 0, 0))
    }
    #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
    {
        ahash::HashMap::default()
    }
}

/// What one branch incarnation holds on this node.
struct HeldParts {
    /// One part (or in-flight build reservation) for each graph node that serves the partition on
    /// this node. The container is already one branch, so the graph node alone keys its parts.
    by_node: ahash::HashMap<NodeRef, HeldNodePart>,
    /// The parts of an earlier incarnation of the same key that this node still holds, newest
    /// first. Each container links the one before it, so no list of incarnations exists.
    earlier: Option<BranchParts>,
    /// What the relay parts of this incarnation were last told, and what a new one starts from.
    standing: BranchStanding,
    /// Monotonic decision sequence that last set `standing`, so decisions delivered after
    /// releasing the partition's lock never roll back a newer one.
    standing_sequence: u64,
}

impl HeldParts {
    /// The relays that have a part here.
    fn relays(&self) -> Vec<NodeRef> {
        let mut relays = Vec::new();
        for (node, part) in &self.by_node {
            if part.relay().is_some() {
                relays.push(node.clone());
            }
        }
        relays
    }
}

impl Default for HeldParts {
    fn default() -> Self {
        Self {
            by_node: parts_map(),
            earlier: None,
            standing: BranchStanding::Undecided,
            standing_sequence: 0,
        }
    }
}

enum HeldNodePart {
    /// One task of this graph node is building the branch's part; a concurrent caller awaits the
    /// token rather than opening the same retained state twice.
    Building(Arc<CancellationToken>),
    Ready(NodePart),
}

impl HeldNodePart {
    fn ready_mut(&mut self) -> Option<&mut NodePart> {
        match self {
            Self::Ready(part) => Some(part),
            Self::Building(_) => None,
        }
    }

    fn relay(&self) -> Option<&RelayPart> {
        match self {
            Self::Ready(part) => part.relay(),
            Self::Building(_) => None,
        }
    }
}

/// Outcome of reserving the exclusive right to build one graph node's part of a branch.
pub(in crate::runtime) enum BeginPartBuild {
    /// This caller exclusively owns building the part; [`PartBuildGuard::finish`] installs it and
    /// wakes any waiter, while dropping the guard cancels the reservation and wakes any waiter.
    Claimed(PartBuildGuard),
    /// Another task of the same graph node is already building this incarnation's part.
    InProgress(Arc<CancellationToken>),
    /// The graph node already holds an installed part in this incarnation or an earlier linked one.
    AlreadyHeld,
}

/// Exclusive build reservation for one `(BranchParts, NodeRef)`.
pub(in crate::runtime) struct PartBuildGuard {
    parts: BranchParts,
    node: NodeRef,
    done: Option<Arc<CancellationToken>>,
}

impl PartBuildGuard {
    /// Installs `part` in place of this reservation and wakes any waiter.
    pub(in crate::runtime) fn finish(mut self, part: NodePart) {
        let done = self.done.take();
        self.parts.finish_building(&self.node, part);
        if let Some(done) = done {
            done.cancel();
        }
    }
}

impl Drop for PartBuildGuard {
    fn drop(&mut self) {
        let Some(done) = self.done.take() else {
            return;
        };
        self.parts.cancel_building(&self.node, &done);
        done.cancel();
    }
}

/// One graph node's part of a branch.
pub(in crate::runtime) enum NodePart {
    Processor(ProcessorBranchPart),
    Generator(GeneratorBranchTaskState),
    Relay(RelayPart),
}

impl NodePart {
    /// The processor part held under a processor's graph node.
    pub(in crate::runtime) fn processor(&mut self) -> &mut ProcessorBranchPart {
        let part = match self {
            Self::Processor(part) => Some(part),
            Self::Generator(_) | Self::Relay(_) => None,
        };
        part.assured("only a processor unit installs a part under a processor's graph node")
    }

    /// The generator state of a part held under a generator's graph node.
    pub(in crate::runtime) fn generator(&mut self) -> &mut GeneratorBranchTaskState {
        let state = match self {
            Self::Generator(state) => Some(state),
            Self::Processor(_) | Self::Relay(_) => None,
        };
        state.assured("only a generator unit installs a part under a generator's graph node")
    }

    /// The relay part held under a relay's graph node.
    fn relay(&self) -> Option<&RelayPart> {
        match self {
            Self::Relay(part) => Some(part),
            Self::Processor(_) | Self::Generator(_) => None,
        }
    }
}

impl BranchParts {
    /// An empty container for `incarnation`, linked to the earlier incarnation's container when
    /// that one still holds a part.
    pub(in crate::runtime) fn new(incarnation: u64, earlier: Option<&BranchParts>) -> Self {
        let earlier = earlier.filter(|earlier| !earlier.is_empty()).cloned();
        Self(Arc::new(BranchPartsInner {
            incarnation,
            held: blocking::Mutex::new(HeldParts {
                by_node: parts_map(),
                earlier,
                standing: BranchStanding::Undecided,
                standing_sequence: 0,
            }),
        }))
    }

    pub(in crate::runtime) fn incarnation(&self) -> u64 {
        self.0.incarnation
    }

    /// Whether two handles name the same container.
    pub(in crate::runtime) fn same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// Whether neither this incarnation nor an earlier one holds a part on this node. A link to an
    /// earlier incarnation whose parts have all ended holds nothing.
    pub(in crate::runtime) fn is_empty(&self) -> bool {
        let mut current = self.clone();
        loop {
            let earlier = {
                let held = current.0.held.lock();
                if !held.by_node.is_empty() {
                    return false;
                }
                held.earlier.clone()
            };
            let Some(earlier) = earlier else {
                return true;
            };
            current = earlier;
        }
    }

    /// Run `visit` with the part `node` holds in this incarnation, if any. The container's lock is
    /// held while `visit` runs, so it must not wait.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the unit's synchronous visit of its own part under the branch's bounded lock"
        )
    )]
    pub(in crate::runtime) fn with_part<T>(
        &self,
        node: &NodeRef,
        visit: impl FnOnce(Option<&mut NodePart>) -> T,
    ) -> T {
        let mut held = self.0.held.lock();
        visit(held.by_node.get_mut(node).and_then(HeldNodePart::ready_mut))
    }

    /// Run `visit` with the part `node` holds in this incarnation, installing the one `create`
    /// makes when it holds none. The container's lock is held meanwhile, so neither may wait.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the unit's synchronous creation and visit of its own part \
                                   under the branch's bounded lock")
    )]
    pub(in crate::runtime) fn with_part_or_install<T>(
        &self,
        node: &NodeRef,
        create: impl FnOnce() -> NodePart,
        visit: impl FnOnce(&mut NodePart) -> T,
    ) -> T {
        let mut cancelled = None;
        let result = {
            let mut held = self.0.held.lock();
            if !matches!(held.by_node.get(node), Some(HeldNodePart::Ready(_))) {
                let replaced = held
                    .by_node
                    .insert(node.clone(), HeldNodePart::Ready(create()));
                if let Some(HeldNodePart::Building(done)) = replaced {
                    cancelled = Some(done);
                }
            }
            let part = held
                .by_node
                .get_mut(node)
                .and_then(HeldNodePart::ready_mut)
                .verified("just installed a ready part for node");
            visit(part)
        };
        if let Some(done) = cancelled {
            done.cancel();
        }
        result
    }

    /// Reserve the exclusive right to build `node`'s part in this incarnation, unless `node`
    /// already holds a part (in this incarnation or an earlier linked one) or another task of
    /// `node` is already building it.
    pub(in crate::runtime) fn begin_building(&self, node: &NodeRef) -> BeginPartBuild {
        let earlier = {
            let held = self.0.held.lock();
            match held.by_node.get(node) {
                Some(HeldNodePart::Ready(_)) => return BeginPartBuild::AlreadyHeld,
                Some(HeldNodePart::Building(done)) => {
                    return BeginPartBuild::InProgress(done.clone());
                }
                None => held.earlier.clone(),
            }
        };
        if earlier.is_some_and(|earlier| earlier.holding(node).is_some()) {
            return BeginPartBuild::AlreadyHeld;
        }
        let mut held = self.0.held.lock();
        match held.by_node.get(node) {
            Some(HeldNodePart::Ready(_)) => BeginPartBuild::AlreadyHeld,
            Some(HeldNodePart::Building(done)) => BeginPartBuild::InProgress(done.clone()),
            None => {
                let done = Arc::new(CancellationToken::new());
                held.by_node
                    .insert(node.clone(), HeldNodePart::Building(done.clone()));
                BeginPartBuild::Claimed(PartBuildGuard {
                    parts: self.clone(),
                    node: node.clone(),
                    done: Some(done),
                })
            }
        }
    }

    /// Complete an exclusive build reservation by installing `part`.
    fn finish_building(&self, node: &NodeRef, part: NodePart) {
        let mut held = self.0.held.lock();
        held.by_node.insert(node.clone(), HeldNodePart::Ready(part));
    }

    /// Remove an uncompleted exclusive build reservation if `done` is still the active marker.
    fn cancel_building(&self, node: &NodeRef, done: &Arc<CancellationToken>) {
        let mut held = self.0.held.lock();
        if matches!(
            held.by_node.get(node),
            Some(HeldNodePart::Building(existing)) if Arc::ptr_eq(existing, done)
        ) {
            held.by_node.remove(node);
        }
    }

    /// Install `node`'s part in this incarnation, returning the part it replaces.
    pub(in crate::runtime) fn install(&self, node: &NodeRef, part: NodePart) -> Option<NodePart> {
        let previous = self
            .0
            .held
            .lock()
            .by_node
            .insert(node.clone(), HeldNodePart::Ready(part));
        match previous {
            Some(HeldNodePart::Ready(part)) => Some(part),
            Some(HeldNodePart::Building(done)) => {
                done.cancel();
                None
            }
            None => None,
        }
    }

    /// Take `node`'s installed part out of this incarnation. An in-flight build reservation is
    /// left to its guard.
    pub(in crate::runtime) fn take(&self, node: &NodeRef) -> Option<NodePart> {
        let mut held = self.0.held.lock();
        if !matches!(held.by_node.get(node), Some(HeldNodePart::Ready(_))) {
            return None;
        }
        match held.by_node.remove(node) {
            Some(HeldNodePart::Ready(part)) => Some(part),
            Some(HeldNodePart::Building(_)) | None => None,
        }
    }

    /// The container of the newest incarnation, this one or an earlier one, in which `node` holds
    /// an installed part.
    pub(in crate::runtime) fn holding(&self, node: &NodeRef) -> Option<BranchParts> {
        let mut current = self.clone();
        loop {
            let earlier = {
                let held = current.0.held.lock();
                if matches!(held.by_node.get(node), Some(HeldNodePart::Ready(_))) {
                    return Some(current.clone());
                }
                held.earlier.clone()
            };
            current = earlier?;
        }
    }

    /// The container of the lifetime `incarnation`, this one or an earlier one of the same key.
    pub(in crate::runtime) fn lifetime(&self, incarnation: u64) -> Option<BranchParts> {
        let mut current = self.clone();
        loop {
            if current.incarnation() == incarnation {
                return Some(current);
            }
            let earlier = current.0.held.lock().earlier.clone();
            current = earlier?;
        }
    }

    /// The container of the lifetime `incarnation` behind this one, linking an empty one after every
    /// lifetime already linked when there is none.
    pub(in crate::runtime) fn link_earlier(&self, incarnation: u64) -> BranchParts {
        let mut current = self.clone();
        loop {
            if current.incarnation() == incarnation {
                return current;
            }
            let next = {
                let mut held = current.0.held.lock();
                held.earlier
                    .get_or_insert_with(|| BranchParts::new(incarnation, None))
                    .clone()
            };
            current = next;
        }
    }

    /// The newest incarnation before this one in which `node` holds a part.
    pub(in crate::runtime) fn earlier_holding(&self, node: &NodeRef) -> Option<BranchParts> {
        self.earlier()?.holding(node)
    }

    /// The container of the incarnation linked behind this one.
    pub(in crate::runtime) fn earlier(&self) -> Option<BranchParts> {
        self.0.held.lock().earlier.clone()
    }

    /// Drop the links to earlier incarnations that hold nothing any more, so their containers are
    /// released once no unit refers to them. The partition's service calls it while nobody can put
    /// a part into one of them.
    pub(super) fn unlink_empty_earlier(&self) {
        let mut current = self.clone();
        loop {
            let next = {
                let mut held = current.0.held.lock();
                while let Some(earlier) = held.earlier.clone() {
                    let earlier_held = earlier.0.held.lock();
                    if !earlier_held.by_node.is_empty() {
                        break;
                    }
                    let skipped = earlier_held.earlier.clone();
                    drop(earlier_held);
                    held.earlier = skipped;
                }
                held.earlier.clone()
            };
            let Some(next) = next else {
                return;
            };
            current = next;
        }
    }

    /// The part `relay` holds in this incarnation.
    pub(in crate::runtime) fn relay_part(&self, relay: &NodeRef) -> Option<RelayPart> {
        self.0.held.lock().by_node.get(relay)?.relay().cloned()
    }

    /// Install the part `create` makes when `relay` holds none in this incarnation, or when it
    /// holds `replacing` (an existing part whose last use already retired it). Otherwise return the
    /// existing part so the caller can begin using it outside the container's and partition's
    /// locks. The container's lock is held while `create` runs, so `create` must not wait or lock
    /// the new part.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "one binding's synchronous creation of the relay's part under the branch's \
                      bounded lock"
        )
    )]
    pub(in crate::runtime) fn install_or_existing_relay_part(
        &self,
        relay: &NodeRef,
        replacing: Option<&RelayPart>,
        create: impl FnOnce(BranchStanding, u64) -> (RelayPart, PartUse),
    ) -> Result<PartUse, RelayPart> {
        let mut held = self.0.held.lock();
        if let Some(existing) = held.by_node.get(relay).and_then(HeldNodePart::relay)
            && replacing.is_none_or(|retired| !existing.same(retired))
        {
            return Err(existing.clone());
        }
        let (part, used) = create(held.standing, held.standing_sequence);
        let left = held
            .by_node
            .insert(relay.clone(), HeldNodePart::Ready(NodePart::Relay(part)));
        drop(held);
        // The part that left its branch may have been the last handle to what it still held.
        drop(left);
        Ok(used)
    }

    /// Take exactly `part`, which `relay` holds in this incarnation or an earlier one, out of its
    /// container.
    pub(in crate::runtime) fn take_relay_part(&self, relay: &NodeRef, part: &RelayPart) {
        let mut current = Some(self.clone());
        while let Some(parts) = current {
            let taken = {
                let mut held = parts.0.held.lock();
                let holds = held
                    .by_node
                    .get(relay)
                    .and_then(HeldNodePart::relay)
                    .is_some_and(|stored| stored.same(part));
                if holds {
                    held.by_node.remove(relay)
                } else {
                    None
                }
            };
            if taken.is_some() {
                return;
            }
            current = parts.earlier();
        }
    }

    /// Take in what the owner's table says at decision `sequence` about this incarnation now, and
    /// tell its relay parts. Each part is told outside the container's lock, because one that
    /// nothing uses any more leaves its container at once.
    pub(in crate::runtime) fn follow_at(&self, standing: BranchStanding, sequence: u64) {
        self.follow_at_inner(standing, sequence, true);
    }

    fn follow_at_inner(
        &self,
        standing: BranchStanding,
        sequence: u64,
        remove_branch_metrics: bool,
    ) {
        let relays = {
            let mut held = self.0.held.lock();
            if sequence < held.standing_sequence {
                return;
            }
            let changed = held.standing != standing;
            held.standing_sequence = sequence;
            if !changed {
                return;
            }
            held.standing = standing;
            held.relays()
        };
        for relay in relays {
            if let Some(part) = self.relay_part(&relay) {
                nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "a branch changes standing only on a partition table decision, not per batch",
                    if remove_branch_metrics {
                        part.follow_at(standing, sequence)
                    } else {
                        part.end_earlier_at(sequence)
                    }
                );
            }
        }
    }

    /// End every relay part of this incarnation as `end` says. They stay here until the container
    /// goes, and each is ended outside its lock, as in [`Self::follow_at`].
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a domain stop ends each branch's relay parts once"
        )
    )]
    pub(super) fn end_relay_parts(&self, end: RelayEnd) {
        let relays = self.0.held.lock().relays();
        for relay in relays {
            if let Some(part) = self.relay_part(&relay) {
                part.end(end);
            }
        }
    }

    /// Tell every incarnation before this one that it ended at decision `sequence`.
    pub(in crate::runtime) fn end_earlier_at(&self, sequence: u64) {
        let mut current = self.earlier();
        while let Some(parts) = current {
            parts.follow_at_inner(BranchStanding::Ended, sequence, false);
            current = parts.earlier();
        }
    }
}

impl std::fmt::Debug for BranchParts {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BranchParts")
            .field("incarnation", &self.0.incarnation)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
#[path = "parts_tests.rs"]
mod tests;
