//! The stored copies of one branch's state that other nodes were told of and still have to fetch.
//!
//! Layer: data plane.
//! - **Owns.** Which copy each node was told of last, the turn to replace the branch's stored copy
//!   or to tell a node of it, and keeping a replaced copy for the nodes that still have to fetch
//!   it.
//! - **Depends on.** The state store's stored and held copies, runtime-state placements and the
//!   unit's published assignment.
//! - **Must not know.** What a copy holds, when the branch publishes or writes one, or how a copy
//!   crosses the interconnect.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::collections::BTreeMap;

use error_stack::Report;
use nervix_models::{CheckpointRevision, ClusterNodeName};
use nervix_primitives::{
    publication::ArcSwapOption,
    sync::{Arc, Mutex, OwnedMutexGuard, StdArc, blocking},
};

use super::{
    CheckpointMetadata, HeldCopy, RuntimePersistenceError, RuntimeStatePlacement,
    RuntimeStateStore, SharedStateAssignment,
};

/// What other nodes were told of the stored copies of one branch's state.
///
/// A node is told of the branch's stored copy and fetches it afterwards, and the branch goes on in
/// between. The copy it was told of stays readable until the node opened it, asked again or stopped
/// being one of the branch's replicas, also when a newer copy replaced it in the store. The store
/// then keeps at most one replaced copy for each replica.
#[derive(Debug)]
pub(super) struct DescribedCopies {
    /// Taken for each change of the branch's stored copy and for telling a node of that copy, so no
    /// copy is replaced between being read and being recorded as what the node was told of. A fetch
    /// never waits for it: the node that fetches already holds memory for the copy's first chunk,
    /// and whoever has the turn may be waiting for memory of the same class.
    turn: StdArc<Mutex<()>>,
    /// Names the branch's replicas. Empty until a schedule is installed.
    assignment: SharedStateAssignment,
    /// Locked for one short read or change of the entries. A kept copy is released only after the
    /// lock is, because its release takes locks of the store.
    described: blocking::Mutex<BTreeMap<ClusterNodeName, DescribedCopy>>,
}

/// The turn to replace the branch's stored copy or to tell a node of it.
#[derive(Debug)]
pub(super) struct StoredCopyTurn {
    _turn: OwnedMutexGuard<()>,
}

/// The copy one node was told of last, while the node still has to fetch it.
#[derive(Debug, Clone)]
enum DescribedCopy {
    /// The copy the store selects for the branch. It becomes a kept one before the branch replaces
    /// it.
    Stored(CheckpointMetadata),
    /// A copy a newer one replaced, which the store keeps for as long as this lives.
    Kept(HeldCopy),
}

impl DescribedCopy {
    fn revision(&self) -> CheckpointRevision {
        match self {
            Self::Stored(metadata) => metadata.revision(),
            Self::Kept(copy) => copy.metadata().revision(),
        }
    }
}

impl Default for DescribedCopies {
    /// The described copies of a branch that no schedule names replicas for yet.
    fn default() -> Self {
        Self {
            turn: StdArc::new(Mutex::new(())),
            assignment: Arc::new(ArcSwapOption::empty()),
            described: blocking::Mutex::new(BTreeMap::new()),
        }
    }
}

impl DescribedCopies {
    /// The described copies of a branch whose replicas `assignment` names.
    pub(super) fn of(assignment: SharedStateAssignment) -> Self {
        Self {
            assignment,
            ..Self::default()
        }
    }

    /// Wait until nothing else replaces the branch's stored copy or tells a node of it.
    pub(super) async fn take_turn(&self) -> StoredCopyTurn {
        StoredCopyTurn {
            _turn: StdArc::clone(&self.turn).lock_owned().await,
        }
    }

    /// Keep the copy the store selects for `placement` if a node was told of it and still has to
    /// fetch it. Whoever replaces that copy calls this first, in the same turn.
    pub(super) async fn keep_stored(
        &self,
        _turn: &StoredCopyTurn,
        placement: &RuntimeStatePlacement,
        store: &RuntimeStateStore,
    ) -> Result<(), Report<RuntimePersistenceError>> {
        self.forget_former_replicas();
        while let Some(stored) = self.awaited() {
            nervix_primitives::task::consume_budget().await;
            let kept = store.keep_selected(placement, stored).await?;
            self.replace_stored(stored, kept);
        }
        Ok(())
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one branch's described copies",
        bound = "one read or change of the entries, at most one for each replica; the guard never \
                 crosses await and no kept copy is released under it",
        reason = "a replica's question and its fetch, and a write of the branch's state, read and \
                  change what each replica was told of"
    )
)]
impl DescribedCopies {
    /// Record that `node` was told of `stored`, the copy the store selects for the branch. Nothing
    /// is kept any longer of what the node was told before.
    pub(super) fn record(
        &self,
        _turn: &StoredCopyTurn,
        node: &ClusterNodeName,
        stored: CheckpointMetadata,
    ) {
        let before = self
            .described
            .lock()
            .insert(node.clone(), DescribedCopy::Stored(stored));
        drop(before);
    }

    /// Keep nothing for `node`, which asks again.
    pub(super) fn forget(&self, node: &ClusterNodeName) {
        let before = self.described.lock().remove(node);
        drop(before);
    }

    /// Keep nothing for `node` once it opened the copy at `revision`, unless it was told of another
    /// copy since.
    pub(super) fn opened(&self, node: &ClusterNodeName, revision: CheckpointRevision) {
        let opened = {
            let mut described = self.described.lock();
            match described.get(node) {
                Some(last) if last.revision() == revision => described.remove(node),
                Some(_) | None => None,
            }
        };
        drop(opened);
    }

    /// The replaced copy the store keeps for `node`, when `revision` is what the node was told of
    /// last.
    pub(super) fn kept(
        &self,
        node: &ClusterNodeName,
        revision: CheckpointRevision,
    ) -> Option<HeldCopy> {
        match self.described.lock().get(node) {
            Some(DescribedCopy::Kept(copy)) if copy.metadata().revision() == revision => {
                Some(copy.clone())
            }
            Some(_) | None => None,
        }
    }

    /// Keep nothing for a node the installed schedule no longer makes a replica of the branch: it
    /// may never ask or fetch again.
    fn forget_former_replicas(&self) {
        let assignment = self.assignment.load();
        let Some(assignment) = assignment.as_deref() else {
            return;
        };
        let Some(owners) = &assignment.checkpoint_owners else {
            return;
        };
        let former: Vec<_> = self
            .described
            .lock()
            .extract_if(.., |node, _| !owners.replicas.contains(node))
            .collect();
        drop(former);
    }

    /// A stored copy that some node still has to fetch.
    fn awaited(&self) -> Option<CheckpointMetadata> {
        for copy in self.described.lock().values() {
            if let DescribedCopy::Stored(metadata) = copy {
                return Some(*metadata);
            }
        }
        None
    }

    /// Give every node that still has to fetch `stored` the copy `kept` of it, or nothing when the
    /// store selected another copy by then.
    fn replace_stored(&self, stored: CheckpointMetadata, kept: Option<HeldCopy>) {
        self.described.lock().retain(|_, copy| {
            if !matches!(copy, DescribedCopy::Stored(metadata) if *metadata == stored) {
                return true;
            }
            let Some(kept) = &kept else {
                return false;
            };
            *copy = DescribedCopy::Kept(kept.clone());
            true
        });
        // Every node may have fetched the copy while it was being kept, so this can release it.
        drop(kept);
    }
}
