//! What the owner of a partition decided for its branches, as it publishes them.
//!
//! Layer: data plane.
//!
//! - **Owns.** The table a partition's owner publishes and the view a cluster node keeps of it: what
//!   was decided for each branch, with what its lifetime records about WASM guest state, the number
//!   of draining branches, the parts this node holds of each branch, and how a view takes a
//!   published change or a complete table.
//! - **Depends on.** One table's linked branches, the containers of a branch's parts, and the change
//!   and table records owners send their followers.
//! - **Must not know.** How a branch is found or sorted, what makes an owner decide about one, how a
//!   change travels, what a read looks for, or Plexus text.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use meticulous::OptionExt as _;
use nervix_interconnect::{BranchDecisionKind, BranchTableEntryWire, BranchTablePublication};
use nervix_models::{BranchWasmStates, ClusterNodeName, RemoteBranchKey, Unit};

use super::{linked_branches::LinkedBranches, parts::BranchParts};
use crate::runtime::{
    BranchKey,
    branch_key_order::{BranchKeyOrder, OrderedBranchKey},
};

/// What the owner decided for one branch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::runtime) struct BranchTableEntry {
    pub(in crate::runtime) incarnation: u64,
    pub(in crate::runtime) draining: bool,
    /// The partition this owner took the branch over from, until that partition confirms it forgot
    /// the branch. The branch stays here at least until then. Only an owner in a partition
    /// transition reads it.
    pub(super) pending_forget: Option<Unit>,
    /// What the lifetime records about the guest state of each WASM processor the partition
    /// divides: its own generation and its recovery budget.
    pub(in crate::runtime) wasm: BranchWasmStates,
    /// Whether this node was following the table as the branch came into it. One that came with a
    /// complete table may have been in it for long. Only a follower's view reads this.
    pub(super) witnessed: bool,
}

impl BranchTableEntry {
    /// A branch that takes input, whose table says nothing else about it: no WASM record yet.
    fn live(incarnation: u64) -> Self {
        Self {
            incarnation,
            draining: false,
            pending_forget: None,
            wasm: BranchWasmStates::none(),
            witnessed: false,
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
        self.draining > 0 && self.entry(key).is_some_and(|entry| entry.draining)
    }

    /// Whether the partition the branch of `key` was taken over from has yet to forget it.
    pub(super) fn awaits_forget(&self, key: &BranchKey) -> bool {
        self.entry(key)
            .is_some_and(|entry| entry.pending_forget.is_some())
    }

    /// Withdraws the mark that `holder` has yet to forget the branch of `key`.
    pub(super) fn confirm_forgotten(&mut self, key: &BranchKey, holder: Unit) {
        if let Some(entry) = self.branches.get_mut(key)
            && entry.pending_forget == Some(holder)
        {
            entry.pending_forget = None;
        }
    }

    /// Adds the branch that begins its lifetime `incarnation` under `key`.
    pub(super) fn admit(
        &mut self,
        key: OrderedBranchKey,
        incarnation: u64,
        pending_forget: Option<Unit>,
    ) {
        let mut entry = BranchTableEntry::live(incarnation);
        entry.pending_forget = pending_forget;
        let replaced = self.branches.insert(key, entry);
        self.uncount_draining(replaced.as_ref());
    }

    pub(super) fn drain(&mut self, key: &BranchKey) {
        if self.branches.drain(key) {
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

    /// Puts `wasm` in place of what the lifetime of `key`'s branch records about WASM guest state.
    pub(super) fn record_wasm(&mut self, key: &BranchKey, wasm: BranchWasmStates) {
        if let Some(entry) = self.branches.get_mut(key) {
            entry.wasm = wasm;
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

/// One branch whose parts this node holds: the owner's decision, and the parts this node runs for
/// it.
#[derive(Clone, Debug)]
pub(in crate::runtime) struct BranchViewEntry {
    /// The owner's decision. It is absent once the owner removed the branch while a unit on this
    /// node still holds a part of it, which the unit stops, or keeps for the claimant of a key
    /// that moved to another partition; the entry leaves the view with its last part.
    pub(super) decision: Option<BranchTableEntry>,
    pub(super) parts: BranchParts,
}

impl BranchViewEntry {
    pub(in crate::runtime) fn decision(&self) -> Option<&BranchTableEntry> {
        self.decision.as_ref()
    }

    pub(in crate::runtime) fn parts(&self) -> &BranchParts {
        &self.parts
    }
}

impl PartialEq for BranchViewEntry {
    fn eq(&self, other: &Self) -> bool {
        self.decision == other.decision && self.parts.same(&other.parts)
    }
}

/// The one view this cluster node keeps of a partition's published table. It has no eviction
/// method and receives only the owner's typed decisions or its complete resynchronization. Each
/// entry holds the owner's decision beside the parts this node runs for the branch.
#[derive(Clone)]
pub(in crate::runtime) struct BranchTableView {
    pub(in crate::runtime) branches: LinkedBranches,
    pub(in crate::runtime) version: u64,
    pub(super) owner: Option<ClusterNodeName>,
    /// Whether `branches` shares its containers directly with the local owner's table and holds no
    /// undecided branches, so a subsequent decision that drops no held part can clone the owner's
    /// table in O(1).
    owner_aligned: bool,
}

impl BranchTableView {
    /// The view of a node that no table of the partition's owner has reached.
    pub(super) fn empty(order: BranchKeyOrder) -> Self {
        Self {
            branches: LinkedBranches::empty(order),
            version: 0,
            owner: None,
            owner_aligned: false,
        }
    }

    /// An empty view for a follower that has not read any partition table yet.
    pub(in crate::runtime) fn unfollowed() -> Self {
        Self::empty(BranchKeyOrder::of(&[]))
    }

    /// The view that shares `table`, the publication of its owner `owner`.
    pub(super) fn of_table(table: &BranchTable, owner: ClusterNodeName) -> Self {
        Self {
            branches: table.branches.clone(),
            version: table.version,
            owner: Some(owner),
            owner_aligned: true,
        }
    }

    /// Whether `publication` leads on from this owner-aligned view without removing or replacing
    /// any branch that still holds a local part, so the view can share the owner's updated table
    /// directly.
    pub(super) fn can_share_owner_table(&self, publication: &BranchTablePublication) -> bool {
        if !self.owner_aligned || publication.follows != self.version {
            return false;
        }
        publication.changes.iter().all(|change| {
            if !matches!(
                change.kind,
                BranchDecisionKind::Remove | BranchDecisionKind::Create
            ) {
                return true;
            }
            BranchKey::from_remote_key(change.key.clone())
                .ok()
                .flatten()
                .is_some_and(|key| self.parts(&key).is_none_or(|parts| parts.is_empty()))
        })
    }

    /// This view updated to share `table` directly on the owner's node.
    pub(super) fn sharing_owner_table(&self, table: &BranchTable) -> Self {
        Self {
            branches: table.branches.clone(),
            version: table.version,
            owner: self.owner.clone(),
            owner_aligned: true,
        }
    }

    /// Every branch the owner holds, draining or not, with its decision, in no particular order.
    pub(in crate::runtime) fn decided(
        &self,
    ) -> impl Iterator<Item = (&BranchKey, &BranchTableEntry)> {
        self.branches.iter()
    }

    /// The branch's parts on this node, also while a removed branch's parts are still stopping.
    pub(in crate::runtime) fn parts(&self, key: &BranchKey) -> Option<BranchParts> {
        self.branches.parts(key)
    }

    /// This complete table, holding the parts `previous` held: a branch of the same incarnation
    /// keeps its container, a new incarnation links the earlier one's parts, and a branch this
    /// table no longer names stays, without a decision, while a part of it remains.
    pub(super) fn adopting_parts(mut self, previous: &BranchTableView) -> Self {
        if self.branches.adopt_parts(&previous.branches) {
            self.owner_aligned = false;
        }
        self
    }

    /// Marks this view as holding local parts that diverged from the owner's table.
    pub(super) fn diverge_from_owner(&mut self) {
        self.owner_aligned = false;
    }

    /// This view without `key`'s parts, for a follower that visits the key again in its next pass.
    pub(in crate::runtime) fn without(&self, key: &BranchKey) -> Self {
        let mut next = self.clone();
        next.branches.without(key);
        next.owner_aligned = false;
        next
    }

    /// This view without `key`'s entry once the owner removed it and its last part left.
    pub(super) fn without_released(&self, key: &BranchKey) -> Option<Self> {
        if !self.branches.is_released(key) {
            return None;
        }
        let mut next = self.clone();
        next.branches.without_released(key);
        Some(next)
    }

    pub(in crate::runtime) fn entry(&self, key: &BranchKey) -> Option<BranchTableEntry> {
        self.branches.get(key).cloned()
    }

    /// The key this table lists `key`'s branch under, when it holds the branch. Both keys are
    /// equal, and each can carry the external partition origin of another record.
    pub(in crate::runtime) fn listed_key(&self, key: &BranchKey) -> Option<&BranchKey> {
        let (listed, _) = self.branches.get_key_value(key)?;
        Some(listed)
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
        next.owner_aligned = false;
        for change in &publication.changes {
            let key = next.decoded(change.key.clone())?;
            match change.kind {
                BranchDecisionKind::Create => {
                    let mut created = BranchTableEntry::live(change.incarnation);
                    created.witnessed = true;
                    created.wasm = change.wasm.clone();
                    next.branches.insert(key, created);
                }
                BranchDecisionKind::Keep => {
                    let held = next.entry(key.key())?;
                    if held.incarnation != change.incarnation {
                        return None;
                    }
                    // A kept branch takes the external origin of the key this change names.
                    let mut kept = BranchTableEntry::live(change.incarnation);
                    kept.witnessed = held.witnessed;
                    kept.wasm = change.wasm.clone();
                    next.branches.replace(key, kept);
                }
                BranchDecisionKind::Drain => {
                    let held = next.entry(key.key())?;
                    if held.incarnation != change.incarnation {
                        return None;
                    }
                    next.branches.drain(key.key());
                }
                BranchDecisionKind::Record => {
                    let entry = next.branches.get_mut(key.key())?;
                    if entry.incarnation != change.incarnation {
                        return None;
                    }
                    entry.wasm = change.wasm.clone();
                }
                BranchDecisionKind::Remove => {
                    let held = next.branches.get(key.key());
                    if held.is_some_and(|entry| entry.incarnation == change.incarnation) {
                        next.branches.release_decision(key.key());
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
                wasm: entry.wasm,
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
                wasm: entry.wasm,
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
            entry.wasm = held.wasm;
            next.branches.insert(key, entry);
        }
        next.version = version;
        next.owner = Some(owner);
        Some(next)
    }
}
