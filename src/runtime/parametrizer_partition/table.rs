//! A partition's branches in the order of their keys.
//!
//! Layer: data plane.
//!
//! - **Owns.** The table a partition's owner publishes and the view a cluster node keeps of it: one
//!   ordered map that finds a branch by its key and is walked from any key on, the number of its
//!   draining branches, and how a view takes a published change or a complete table.
//! - **Depends on.** The order of a parametrizer's keys, and the change and table records owners send
//!   their followers.
//! - **Must not know.** What makes an owner decide about a branch, how a change travels, what a read
//!   looks for, or Plexus text.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use imbl::{GenericOrdMap, shared_ptr::DefaultSharedPtr};
use meticulous::OptionExt as _;
use nervix_interconnect::{BranchDecisionKind, BranchTableEntryWire, BranchTablePublication};
use nervix_models::{ClusterNodeName, RemoteBranchKey, Unit};

use crate::runtime::{
    BranchKey,
    branch_key_order::{BranchKeyOrder, BranchSortKey, OrderedBranchKey},
};

/// A partition's branches in the order of their keys. The message path finds one branch in it, and
/// a read walks it from any key on.
pub(super) type BranchMap = GenericOrdMap<BranchSortKey, TableBranch, DefaultSharedPtr>;

/// One branch of a table: its key, whose values sort it there, and what the owner decided for it.
#[derive(Clone)]
pub(in crate::runtime) struct TableBranch {
    pub(in crate::runtime) key: BranchKey,
    pub(in crate::runtime) entry: BranchTableEntry,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::runtime) struct BranchTableEntry {
    pub(in crate::runtime) incarnation: u64,
    pub(in crate::runtime) draining: bool,
    /// The partition this owner took the branch over from, until that partition confirms it forgot
    /// the branch. The branch stays here at least until then. Only an owner in a partition
    /// transition reads it.
    pub(super) pending_forget: Option<Unit>,
}

/// The owner's immutable publication. Only the owner constructs its next value.
#[derive(Clone)]
pub(in crate::runtime) struct BranchTable {
    order: BranchKeyOrder,
    pub(in crate::runtime) branches: BranchMap,
    /// How many of `branches` drain. Only a partition transition drains a branch, so an owner
    /// that counts them asks about single branches only while one lasts.
    draining: usize,
    pub(in crate::runtime) version: u64,
}

impl BranchTable {
    pub(super) fn empty(order: BranchKeyOrder) -> Self {
        Self {
            order,
            branches: BranchMap::new(),
            draining: 0,
            version: 0,
        }
    }

    /// `key` in this table's order, or nothing when its parametrizer declares other key fields.
    pub(in crate::runtime) fn ordered(&self, key: BranchKey) -> Option<OrderedBranchKey> {
        self.order.ordered(key)
    }

    pub(super) fn entry(&self, key: &BranchKey) -> Option<BranchTableEntry> {
        let branch = self.branches.get(&self.order.sort_bytes(key)?)?;
        Some(branch.entry)
    }

    /// How many branches a claimant took over, so that they only wait to be forgotten.
    pub(super) fn draining(&self) -> usize {
        self.draining
    }

    /// Whether a claimant took the branch of `key` over, so that it only waits to be forgotten.
    pub(super) fn is_draining(&self, key: &BranchKey) -> bool {
        self.draining > 0 && self.entry(key).is_some_and(|entry| entry.draining)
    }

    /// Whether the partition the branch of `key` was taken over from has yet to forget it.
    pub(super) fn awaits_forget(&self, key: &BranchKey) -> bool {
        self.entry(key)
            .is_some_and(|entry| entry.pending_forget.is_some())
    }

    /// Withdraws the mark that `holder` has yet to forget the branch of `key`.
    pub(super) fn confirm_forgotten(&mut self, key: &BranchKey, holder: Unit) {
        let Some(sort_bytes) = self.order.sort_bytes(key) else {
            return;
        };
        if let Some(branch) = self.branches.get_mut(&sort_bytes)
            && branch.entry.pending_forget == Some(holder)
        {
            branch.entry.pending_forget = None;
        }
    }

    /// Adds the branch that begins its lifetime `incarnation` under `key`.
    pub(super) fn admit(
        &mut self,
        key: OrderedBranchKey,
        incarnation: u64,
        pending_forget: Option<Unit>,
    ) {
        let (sort_key, key) = key.into_parts();
        let entry = BranchTableEntry {
            incarnation,
            draining: false,
            pending_forget,
        };
        let replaced = self.branches.insert(sort_key, TableBranch { key, entry });
        self.uncount_draining(replaced);
    }

    pub(super) fn drain(&mut self, key: &BranchKey) {
        let Some(sort_bytes) = self.order.sort_bytes(key) else {
            return;
        };
        if let Some(branch) = self.branches.get_mut(&sort_bytes)
            && !branch.entry.draining
        {
            branch.entry.draining = true;
            self.draining = self
                .draining
                .checked_add(1)
                .verified("the table counts at most its own entries");
        }
    }

    pub(super) fn remove(&mut self, key: &BranchKey) -> Option<BranchTableEntry> {
        let removed = self.branches.remove(&self.order.sort_bytes(key)?)?;
        let entry = removed.entry;
        self.uncount_draining(Some(removed));
        Some(entry)
    }

    /// Forgets that `gone` drained, when it did, after it left the table.
    fn uncount_draining(&mut self, gone: Option<TableBranch>) {
        if gone.is_some_and(|gone| gone.entry.draining) {
            self.draining = self
                .draining
                .checked_sub(1)
                .verified("the entry was counted when it began to drain");
        }
    }

    /// Stores `key` in place of the equal one, whose external origin it replaces.
    pub(super) fn replace_key(&mut self, key: OrderedBranchKey) {
        let (sort_key, key) = key.into_parts();
        let branch = self
            .branches
            .get_mut(&sort_key)
            .verified("the registry replaced the origin of a branch this table holds");
        branch.key = key;
    }
}

/// The one view this cluster node keeps of a partition's published table. It has no eviction
/// method and receives only the owner's typed decisions or its complete resynchronization.
#[derive(Clone)]
pub(in crate::runtime) struct BranchTableView {
    pub(super) order: BranchKeyOrder,
    pub(in crate::runtime) branches: BranchMap,
    pub(in crate::runtime) version: u64,
    pub(super) owner: Option<ClusterNodeName>,
}

impl BranchTableView {
    /// The view of a node that no table of the partition's owner has reached.
    pub(super) fn empty(order: BranchKeyOrder) -> Self {
        Self {
            order,
            branches: BranchMap::new(),
            version: 0,
            owner: None,
        }
    }

    /// The view that shares `table`, the publication of its owner `owner`.
    pub(super) fn of_table(table: &BranchTable, owner: ClusterNodeName) -> Self {
        Self {
            order: table.order.clone(),
            branches: table.branches.clone(),
            version: table.version,
            owner: Some(owner),
        }
    }

    pub(in crate::runtime) fn entry(&self, key: &BranchKey) -> Option<BranchTableEntry> {
        let branch = self.branches.get(&self.order.sort_bytes(key)?)?;
        Some(branch.entry)
    }

    /// `key` as the table lists it, which also knows what external partition an inherited key came
    /// from.
    pub(in crate::runtime) fn listed_key(&self, key: &BranchKey) -> Option<&BranchKey> {
        let branch = self.branches.get(&self.order.sort_bytes(key)?)?;
        Some(&branch.key)
    }

    /// The keys of the table's branches, in the order of the table.
    pub(in crate::runtime) fn keys(&self) -> impl Iterator<Item = &BranchKey> {
        self.branches.values().map(|branch| &branch.key)
    }

    /// A change's key in this view's order, or nothing when it is no key of the parametrizer.
    fn decoded(&self, key: RemoteBranchKey) -> Option<OrderedBranchKey> {
        self.order
            .ordered(BranchKey::from_remote_key(key).ok().flatten()?)
    }

    /// This view after `publication`, or nothing when the change does not lead on from this view.
    /// A view at another revision than the one the change follows either missed a change before it
    /// or already has it.
    pub(in crate::runtime) fn apply(&self, publication: &BranchTablePublication) -> Option<Self> {
        if publication.follows != self.version {
            return None;
        }
        let mut next = self.clone();
        for change in &publication.changes {
            let (sort_key, key) = next.decoded(change.key.clone())?.into_parts();
            match change.kind {
                BranchDecisionKind::Create | BranchDecisionKind::Keep => {
                    if change.kind == BranchDecisionKind::Keep
                        && next.branches.get(&sort_key)?.entry.incarnation != change.incarnation
                    {
                        return None;
                    }
                    let entry = BranchTableEntry {
                        incarnation: change.incarnation,
                        draining: false,
                        pending_forget: None,
                    };
                    // A kept branch takes the external origin of the key this change names.
                    next.branches.insert(sort_key, TableBranch { key, entry });
                }
                BranchDecisionKind::Drain => {
                    let entry = &mut next.branches.get_mut(&sort_key)?.entry;
                    if entry.incarnation != change.incarnation {
                        return None;
                    }
                    entry.draining = true;
                }
                BranchDecisionKind::Remove => {
                    if next
                        .branches
                        .get(&sort_key)
                        .is_some_and(|branch| branch.entry.incarnation == change.incarnation)
                    {
                        next.branches.remove(&sort_key);
                    }
                }
            }
        }
        next.version = publication.version;
        Some(next)
    }

    /// At most `count` of this table's branches after its first `start`, as the owner sends them to
    /// a node that asks for the whole table. [`Self::replace_from_wire`] reads them.
    pub(super) fn wire_entries(&self, start: usize, count: usize) -> Vec<BranchTableEntryWire> {
        let branches = self.branches.values().skip(start).take(count);
        let entries = branches.map(|branch| BranchTableEntryWire {
            key: BranchKey::to_remote_key(&Some(branch.key.clone())),
            incarnation: branch.entry.incarnation,
            draining: branch.entry.draining,
        });
        entries.collect()
    }

    /// The table at `version` of its owner `owner`, whose branches are `entries`, or nothing when
    /// one of them has no key of the parametrizer.
    pub(in crate::runtime) fn replace_from_wire(
        order: BranchKeyOrder,
        owner: ClusterNodeName,
        version: u64,
        entries: Vec<BranchTableEntryWire>,
    ) -> Option<Self> {
        let mut next = Self::empty(order);
        for held in entries {
            let (sort_key, key) = next.decoded(held.key)?.into_parts();
            let entry = BranchTableEntry {
                incarnation: held.incarnation,
                draining: held.draining,
                pending_forget: None,
            };
            next.branches.insert(sort_key, TableBranch { key, entry });
        }
        next.version = version;
        next.owner = Some(owner);
        Some(next)
    }
}
