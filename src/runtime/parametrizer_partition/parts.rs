//! The parts one cluster node runs for one branch of a parametrizer partition.
//!
//! Layer: data plane.
//!
//! - **Owns.** One branch incarnation's parts on this node, one for each graph node that serves
//!   the partition here, and the earlier incarnations' parts of the same key that this node is
//!   still stopping or holding for a claimant.
//! - **Depends on.** The processor and generator parts it holds.
//! - **Must not know.** Another branch, the partition's decisions, or how a part runs.
//!
//! A branch is the owner of everything that exists for its key. Its entry in the node's view of
//! the partition's table holds this container, so a unit reaches its branch's part only through
//! the partition. Each part is changed only by the unit of its graph node; the container's lock
//! orders those units' short accesses and is never held across an await.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use meticulous::OptionExt as _;
use nervix_models::NodeRef;
use nervix_primitives::sync::{Arc, blocking};

use super::super::{
    generator::GeneratorBranchTaskState, processor_partition_moves::ProcessorBranchPart,
};

/// The parts one cluster node runs for one incarnation of one branch. Cloning shares the same
/// container; two handles are the same container when [`Self::same`] says so.
#[derive(Clone)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "the branch owns its parts; each graph node's unit changes only its own part, \
                  and the lock orders those units' accesses to the one container",
        key = "one branch incarnation on this node",
        bound = "one synchronous access by a unit serving the branch at a time, at most one per \
                 graph node of its subgraph; the guard never crosses an await"
    )
)]
pub(in crate::runtime) struct BranchParts(Arc<BranchPartsInner>);

struct BranchPartsInner {
    incarnation: u64,
    held: blocking::Mutex<HeldParts>,
}

/// What one branch incarnation holds on this node.
#[derive(Default)]
struct HeldParts {
    /// One part for each graph node that serves the partition on this node and has instantiated
    /// its part. The container is already one branch, so the graph node alone keys its parts.
    by_node: ahash::HashMap<NodeRef, NodePart>,
    /// The parts of an earlier incarnation of the same key that this node still holds, newest
    /// first. Each container links the one before it, so no list of incarnations exists.
    earlier: Option<BranchParts>,
}

/// One graph node's part of a branch.
pub(in crate::runtime) enum NodePart {
    Processor(ProcessorBranchPart),
    Generator(GeneratorBranchTaskState),
}

impl NodePart {
    /// The processor part held under a processor's graph node.
    pub(in crate::runtime) fn processor(&mut self) -> &mut ProcessorBranchPart {
        let part = match self {
            Self::Processor(part) => Some(part),
            Self::Generator(_) => None,
        };
        part.assured("only a processor unit installs a part under a processor's graph node")
    }

    /// The generator state of a part held under a generator's graph node.
    pub(in crate::runtime) fn generator(&mut self) -> &mut GeneratorBranchTaskState {
        let state = match self {
            Self::Generator(state) => Some(state),
            Self::Processor(_) => None,
        };
        state.assured("only a generator unit installs a part under a generator's graph node")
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
                by_node: ahash::HashMap::default(),
                earlier,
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
        visit(held.by_node.get_mut(node))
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
        let mut held = self.0.held.lock();
        if let Some(part) = held.by_node.get_mut(node) {
            return visit(part);
        }
        visit(held.by_node.entry(node.clone()).or_insert_with(create))
    }

    /// Install `node`'s part in this incarnation, returning the part it replaces.
    pub(in crate::runtime) fn install(&self, node: &NodeRef, part: NodePart) -> Option<NodePart> {
        self.0.held.lock().by_node.insert(node.clone(), part)
    }

    /// Take `node`'s part out of this incarnation. An earlier incarnation that holds nothing any
    /// more is unlinked as its last part leaves.
    pub(in crate::runtime) fn take(&self, node: &NodeRef) -> Option<NodePart> {
        self.0.held.lock().by_node.remove(node)
    }

    /// The container of the newest incarnation, this one or an earlier one, in which `node` holds
    /// a part.
    pub(in crate::runtime) fn holding(&self, node: &NodeRef) -> Option<BranchParts> {
        let mut current = self.clone();
        loop {
            let earlier = {
                let held = current.0.held.lock();
                if held.by_node.contains_key(node) {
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
        let earlier = self.0.held.lock().earlier.clone()?;
        earlier.holding(node)
    }

    /// Drop the links to earlier incarnations that hold nothing any more, so their containers
    /// are released once no unit refers to them.
    pub(in crate::runtime) fn unlink_empty_earlier(&self) {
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
