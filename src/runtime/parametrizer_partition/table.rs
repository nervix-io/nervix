//! What the owner of a partition decided for its branches, as it publishes them.
//!
//! Layer: data plane.
//!
//! - **Owns.** The table a partition's owner publishes and the view a cluster node keeps of it: what
//!   was decided for each branch, which copies of it the owner still has to have forgotten, the
//!   number of draining branches, and how a view takes a published change or a complete table.
//! - **Depends on.** One table's linked branches, and the change and table records owners send their
//!   followers.
//! - **Must not know.** How a branch is found or sorted, what makes an owner decide about one, how a
//!   change travels, what a read looks for, or Plexus text.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use meticulous::OptionExt as _;
use nervix_interconnect::{BranchDecisionKind, BranchTableEntryWire, BranchTablePublication};
use nervix_models::{ClusterNodeName, RemoteBranchKey};
use nervix_primitives::sync::Arc;

use super::{linked_branches::LinkedBranches, owed_forgets::OwedForget};
use crate::runtime::{
    BranchKey,
    branch_key_order::{BranchKeyOrder, OrderedBranchKey},
};

/// What the owner decided for one branch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::runtime) struct BranchTableEntry {
    pub(in crate::runtime) incarnation: u64,
    pub(in crate::runtime) draining: bool,
    /// The copies of a branch this owner took over, until the partitions that have them confirm
    /// that they forgot the branch. The branch stays here at least until then. Only an owner in a
    /// partition transition reads it.
    pub(super) pending_forget: Option<Arc<OwedForget>>,
}

impl BranchTableEntry {
    /// A branch that takes input, whose table says nothing else about it.
    fn live(incarnation: u64) -> Self {
        Self {
            incarnation,
            draining: false,
            pending_forget: None,
        }
    }
}

/// The owner's immutable publication. Only the owner constructs its next value.
#[derive(Clone)]
pub(in crate::runtime) struct BranchTable {
    pub(in crate::runtime) branches: LinkedBranches,
    /// How many of `branches` drain. Only a partition transition drains a branch, so an owner
    /// that counts them asks about single branches only while one lasts.
    draining: usize,
    pub(in crate::runtime) version: u64,
}

impl BranchTable {
    pub(super) fn empty(order: BranchKeyOrder) -> Self {
        Self {
            branches: LinkedBranches::empty(order),
            draining: 0,
            version: 0,
        }
    }

    /// `key` in this table's order, or nothing when its parametrizer declares other key fields.
    pub(in crate::runtime) fn ordered(&self, key: BranchKey) -> Option<OrderedBranchKey> {
        self.branches.order().ordered(key)
    }

    pub(super) fn entry(&self, key: &BranchKey) -> Option<BranchTableEntry> {
        self.branches.get(key).cloned()
    }

    /// How many branches a claimant took over, so that they only wait to be forgotten.
    pub(super) fn draining(&self) -> usize {
        self.draining
    }

    /// Whether a claimant took the branch of `key` over, so that it only waits to be forgotten.
    pub(super) fn is_draining(&self, key: &BranchKey) -> bool {
        self.draining > 0 && self.branches.get(key).is_some_and(|entry| entry.draining)
    }

    /// The copies of the branch of `key` that other partitions have yet to forget.
    pub(super) fn owed_forget(&self, key: &BranchKey) -> Option<&Arc<OwedForget>> {
        self.branches.get(key)?.pending_forget.as_ref()
    }

    /// Changes which copies of the branch of `key` other partitions have yet to forget.
    pub(super) fn owe_forget(&mut self, key: &BranchKey, owed: Option<Arc<OwedForget>>) {
        self.branches
            .get_mut(key)
            .verified("whoever changes what is owed for a branch found it in this table")
            .pending_forget = owed;
    }

    /// Withdraws the mark that the partitions `owed` names have yet to forget the branch of `key`,
    /// unless the table owes another forget for it by now.
    pub(super) fn confirm_forgotten(&mut self, key: &BranchKey, owed: &Arc<OwedForget>) {
        if let Some(entry) = self.branches.get_mut(key)
            && entry.pending_forget.as_ref() == Some(owed)
        {
            entry.pending_forget = None;
        }
    }

    /// Adds the branch that begins its lifetime `incarnation` under `key`.
    pub(super) fn admit(
        &mut self,
        key: OrderedBranchKey,
        incarnation: u64,
        pending_forget: Option<Arc<OwedForget>>,
    ) {
        let mut entry = BranchTableEntry::live(incarnation);
        entry.pending_forget = pending_forget;
        let replaced = self.branches.insert(key, entry);
        self.uncount_draining(replaced.as_ref());
    }

    pub(super) fn drain(&mut self, key: &BranchKey) {
        if let Some(entry) = self.branches.get_mut(key)
            && !entry.draining
        {
            entry.draining = true;
            self.draining = self
                .draining
                .checked_add(1)
                .verified("the table counts at most its own entries");
        }
    }

    pub(super) fn remove(&mut self, key: &BranchKey) -> Option<BranchTableEntry> {
        let removed = self.branches.remove(key);
        self.uncount_draining(removed.as_ref());
        removed
    }

    /// Forgets that the branch `gone` drained, when it did, after it left the table.
    fn uncount_draining(&mut self, gone: Option<&BranchTableEntry>) {
        if gone.is_some_and(|gone| gone.draining) {
            self.draining = self
                .draining
                .checked_sub(1)
                .verified("the entry was counted when it began to drain");
        }
    }

    /// Stores `key` in place of the equal one, whose external origin it replaces.
    pub(super) fn replace_key(&mut self, key: OrderedBranchKey) {
        let entry = self
            .entry(key.key())
            .verified("the registry replaced the origin of a branch this table holds");
        self.branches
            .replace(key, entry)
            .verified("the table held the branch in the step above");
    }
}

/// The one view this cluster node keeps of a partition's published table. It has no eviction
/// method and receives only the owner's typed decisions or its complete resynchronization.
#[derive(Clone)]
pub(in crate::runtime) struct BranchTableView {
    pub(in crate::runtime) branches: LinkedBranches,
    pub(in crate::runtime) version: u64,
    pub(super) owner: Option<ClusterNodeName>,
}

impl BranchTableView {
    /// The view of a node that no table of the partition's owner has reached.
    pub(super) fn empty(order: BranchKeyOrder) -> Self {
        Self {
            branches: LinkedBranches::empty(order),
            version: 0,
            owner: None,
        }
    }

    /// The view that shares `table`, the publication of its owner `owner`.
    pub(super) fn of_table(table: &BranchTable, owner: ClusterNodeName) -> Self {
        Self {
            branches: table.branches.clone(),
            version: table.version,
            owner: Some(owner),
        }
    }

    pub(in crate::runtime) fn entry(&self, key: &BranchKey) -> Option<BranchTableEntry> {
        self.branches.get(key).cloned()
    }

    /// The order in which this table keeps its branches.
    pub(in crate::runtime) fn order(&self) -> &BranchKeyOrder {
        self.branches.order()
    }

    /// The keys of the table's branches, in the order of the table.
    pub(in crate::runtime) fn keys(&self) -> impl Iterator<Item = &BranchKey> {
        self.branches.keys()
    }

    /// A change's key in this view's order, or nothing when it is no key of the parametrizer.
    fn decoded(&self, key: RemoteBranchKey) -> Option<OrderedBranchKey> {
        let key = BranchKey::from_remote_key(key).ok().flatten()?;
        self.branches.order().ordered(key)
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
            let key = next.decoded(change.key.clone())?;
            match change.kind {
                BranchDecisionKind::Create => {
                    next.branches
                        .insert(key, BranchTableEntry::live(change.incarnation));
                }
                BranchDecisionKind::Keep => {
                    if next.entry(key.key())?.incarnation != change.incarnation {
                        return None;
                    }
                    // A kept branch takes the external origin of the key this change names.
                    next.branches
                        .replace(key, BranchTableEntry::live(change.incarnation));
                }
                BranchDecisionKind::Drain => {
                    let entry = next.branches.get_mut(key.key())?;
                    if entry.incarnation != change.incarnation {
                        return None;
                    }
                    entry.draining = true;
                }
                BranchDecisionKind::Remove => {
                    let held = next.branches.get(key.key());
                    if held.is_some_and(|entry| entry.incarnation == change.incarnation) {
                        next.branches.remove(key.key());
                    }
                }
            }
        }
        next.version = publication.version;
        Some(next)
    }

    /// At most `count` of this table's branches after its first `start`, as the owner sends them to
    /// a node that asks for the whole table. [`Self::replace_from_wire`] reads them.
    ///
    /// The pages are cut from the order of the keys. So they fit together even when the owner's
    /// node built its table anew between two of them, at the version it had.
    #[cfg(test)]
    pub(super) fn wire_entries(&self, start: usize, count: usize) -> Vec<BranchTableEntryWire> {
        let mut entries = Vec::new();
        for key in self.keys().skip(start).take(count) {
            let entry = self
                .entry(key)
                .assured("the table finds each branch it lists by the branch's key");
            entries.push(BranchTableEntryWire {
                key: BranchKey::to_remote_key(&Some(key.clone())),
                incarnation: entry.incarnation,
                draining: entry.draining,
            });
        }
        entries
    }

    /// At most `max_count` of this table's branches after its first `start` whose estimated wire
    /// footprint stays within `byte_budget` (always taking at least one entry when `start` is in
    /// bounds so paging makes progress or surfaces an oversized single entry).
    pub(super) fn wire_entries_within_budget(
        &self,
        start: usize,
        max_count: usize,
        byte_budget: u64,
    ) -> Vec<BranchTableEntryWire> {
        let base_entry_bytes =
            u64::try_from(std::mem::size_of::<BranchTableEntryWire>()).unwrap_or(u64::MAX);
        let mut entries = Vec::new();
        let mut estimated_bytes = 0_u64;
        for key in self.keys().skip(start).take(max_count) {
            let key_bytes = u64::try_from(key.as_str().len()).unwrap_or(u64::MAX);
            let next_bytes = base_entry_bytes
                .checked_add(key_bytes)
                .and_then(|entry_bytes| estimated_bytes.checked_add(entry_bytes));
            if !entries.is_empty() && next_bytes.is_none_or(|total| total > byte_budget) {
                break;
            }
            estimated_bytes = next_bytes.unwrap_or(u64::MAX);
            let entry = self
                .entry(key)
                .assured("the table finds each branch it lists by the branch's key");
            entries.push(BranchTableEntryWire {
                key: BranchKey::to_remote_key(&Some(key.clone())),
                incarnation: entry.incarnation,
                draining: entry.draining,
            });
        }
        entries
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
            let key = next.decoded(held.key)?;
            let mut entry = BranchTableEntry::live(held.incarnation);
            entry.draining = held.draining;
            next.branches.insert(key, entry);
        }
        next.version = version;
        next.owner = Some(owner);
        Some(next)
    }
}
