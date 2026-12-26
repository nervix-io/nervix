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

use imbl::{GenericOrdMap, shared_ptr::DefaultSharedPtr};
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

/// A branch key in one partition's view of the parts this node holds, ordered by its fingerprint
/// and then its canonical text. Every key of one view has its parametrizer's key schema, whose field
/// types are fixed, so the canonical text identifies the typed key and this order agrees with key
/// equality.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::runtime) struct ViewKey(pub(super) BranchKey);

impl ViewKey {
    pub(in crate::runtime) fn key(&self) -> &BranchKey {
        &self.0
    }
}

impl Ord for ViewKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.identity_order(&other.0)
    }
}

impl PartialOrd for ViewKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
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

/// The branches whose parts this node holds, with the owner's decision about each. A unit compares
/// two versions of it, which visits only what changed between them.
pub(in crate::runtime) type BranchViewMap = GenericOrdMap<ViewKey, BranchViewEntry, DefaultSharedPtr>;

/// The one view this cluster node keeps of a partition's published table. It has no eviction
/// method and receives only the owner's typed decisions or its complete resynchronization. Beside
/// the owner's decisions, which a record's lookup and a read use, it holds the parts this node runs
/// for each branch.
#[derive(Clone)]
pub(in crate::runtime) struct BranchTableView {
    pub(in crate::runtime) branches: LinkedBranches,
    /// Every branch the owner decided about, with the parts this node holds of it, and every
    /// branch the owner removed while a part of it remains here.
    pub(in crate::runtime) held: BranchViewMap,
    pub(in crate::runtime) version: u64,
    pub(super) owner: Option<ClusterNodeName>,
}

impl BranchTableView {
    /// The view of a node that no table of the partition's owner has reached.
    pub(super) fn empty(order: BranchKeyOrder) -> Self {
        Self {
            branches: LinkedBranches::empty(order),
            held: BranchViewMap::new(),
            version: 0,
            owner: None,
        }
    }

    /// An empty view for a follower that has not read any partition table yet.
    pub(in crate::runtime) fn unfollowed() -> Self {
        Self::empty(BranchKeyOrder::of(&[]))
    }

    /// The view that shares `table`, the publication of its owner `owner`, with a new container
    /// for each of its branches.
    pub(super) fn of_table(table: &BranchTable, owner: ClusterNodeName) -> Self {
        let mut held = BranchViewMap::new();
        for (key, entry) in table.branches.iter() {
            held.insert(
                ViewKey(key.clone()),
                BranchViewEntry {
                    decision: Some(entry.clone()),
                    parts: BranchParts::new(entry.incarnation, None),
                },
            );
        }
        Self {
            branches: table.branches.clone(),
            held,
            version: table.version,
            owner: Some(owner),
        }
    }

    /// This view with the branches of `table`, whose decisions this view already shows, so the
    /// node keeps each of them once.
    pub(super) fn sharing_branches_of(mut self, table: &BranchTable) -> Self {
        self.branches = table.branches.clone();
        self
    }

    /// Every branch the owner holds, draining or not, with its decision, in the order of the table.
    pub(in crate::runtime) fn decided(&self) -> impl Iterator<Item = (&BranchKey, &BranchTableEntry)> {
        self.branches.iter()
    }

    /// The branch's parts on this node, also while a removed branch's parts are still stopping.
    pub(in crate::runtime) fn parts(&self, key: &BranchKey) -> Option<BranchParts> {
        Some(self.held.get(&ViewKey(key.clone()))?.parts.clone())
    }

    /// Record `decision` for `key` beside the parts this node holds, keeping the parts of the same
    /// incarnation and linking those of an earlier one that this node still holds.
    fn hold_decision(&mut self, key: &BranchKey, decision: BranchTableEntry) {
        let key = ViewKey(key.clone());
        // The key decided takes the place of an equal one held, which may name another external
        // partition.
        let parts = match self.held.remove(&key) {
            Some(existing) if existing.parts.incarnation() == decision.incarnation => {
                existing.parts.clone()
            }
            Some(existing) => BranchParts::new(decision.incarnation, Some(&existing.parts)),
            None => BranchParts::new(decision.incarnation, None),
        };
        self.held.insert(
            key,
            BranchViewEntry {
                decision: Some(decision),
                parts,
            },
        );
    }

    /// Remove `key`'s decision from the parts this node holds. Its entry stays, without a decision,
    /// while this node still holds a part of it.
    fn release_decision(&mut self, key: &BranchKey) {
        let key = ViewKey(key.clone());
        let Some(entry) = self.held.get_mut(&key) else {
            return;
        };
        if entry.parts.is_empty() {
            self.held.remove(&key);
        } else {
            entry.decision = None;
        }
    }

    /// Show the owner's present decision about `key`, or its absence, beside the parts this node
    /// holds.
    fn follow_decision(&mut self, key: &BranchKey) {
        match self.branches.get(key).cloned() {
            Some(decision) => self.hold_decision(key, decision),
            None => self.release_decision(key),
        }
    }

    /// This complete table, holding the parts `previous` held: a branch of the same incarnation
    /// keeps its container, a new incarnation links the earlier one's parts, and a branch this
    /// table no longer names stays, without a decision, while a part of it remains.
    pub(super) fn adopting_parts(mut self, previous: &BranchTableView) -> Self {
        for (key, entry) in previous.held.iter() {
            match self.held.get_mut(key) {
                Some(next) if next.parts.incarnation() == entry.parts.incarnation() => {
                    next.parts = entry.parts.clone();
                }
                Some(next) => {
                    if !entry.parts.is_empty() {
                        next.parts = BranchParts::new(next.parts.incarnation(), Some(&entry.parts));
                    }
                }
                None => {
                    if !entry.parts.is_empty() {
                        self.held.insert(
                            key.clone(),
                            BranchViewEntry {
                                decision: None,
                                parts: entry.parts.clone(),
                            },
                        );
                    }
                }
            }
        }
        self
    }

    /// This view without `key`'s parts, for a follower that visits the key again in its next pass.
    pub(in crate::runtime) fn without(&self, key: &BranchKey) -> Self {
        let mut next = self.clone();
        next.held.remove(&ViewKey(key.clone()));
        next
    }

    /// This view without `key`'s entry once the owner removed it and its last part left.
    pub(super) fn without_released(&self, key: &BranchKey) -> Option<Self> {
        let key = ViewKey(key.clone());
        let entry = self.held.get(&key)?;
        if entry.decision.is_some() || !entry.parts.is_empty() {
            return None;
        }
        let mut next = self.clone();
        next.held.remove(&key);
        Some(next)
    }

    pub(in crate::runtime) fn entry(&self, key: &BranchKey) -> Option<BranchTableEntry> {
        self.branches.get(key).cloned()
    }

    /// `key` as the table lists it, which also knows what external partition an inherited key came
    /// from.
    pub(in crate::runtime) fn listed_key(&self, key: &BranchKey) -> Option<&BranchKey> {
        let (listed, _) = self.branches.get_key_value(key)?;
        Some(listed)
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
            let plain = key.key().clone();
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
                    let entry = next.branches.get_mut(key.key())?;
                    if entry.incarnation != change.incarnation {
                        return None;
                    }
                    entry.draining = true;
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
                        next.branches.remove(key.key());
                    }
                }
            }
            next.follow_decision(&plain);
        }
        next.version = publication.version;
        Some(next)
    }

    /// At most `count` of this table's branches after its first `start`, as the owner sends them to
    /// a node that asks for the whole table. [`Self::replace_from_wire`] reads them.
    ///
    /// The pages are cut from the order of the keys. So they fit together even when the owner's
    /// node built its table anew between two of them, at the version it had.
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
            let plain = key.key().clone();
            let mut entry = BranchTableEntry::live(held.incarnation);
            entry.draining = held.draining;
            entry.wasm = held.wasm;
            next.branches.insert(key, entry);
            next.follow_decision(&plain);
        }
        next.version = version;
        next.owner = Some(owner);
        Some(next)
    }
}
