//! What a reorderer route or a correlator side holds, kept so that a copy of it as of the end of
//! any event costs two pointer copies, for inspections answered while the branch's next event runs.
//!
//! Layer: data plane.
//! - **Owns.** The journal one holder keeps of the entries it holds, and the immutable snapshots
//!   of it an inspection reads.
//! - **Depends on.** Shared immutable ownership.
//! - **Must not know.** Processors, acknowledgements, inspections or the branch task.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{mem::size_of, num::NonZeroU64};

use ahash::HashSet;
use meticulous::OptionExt as _;
use nervix_execution::{HeldBytes, HeldLine};
use nervix_primitives::sync::Arc;

use super::state_memory::slots;
use crate::std_collection_memory::{hash_set_bytes, hash_table_peak};

/// Where a journal lists one entry it holds: entries are listed in the order they were held. The
/// identity is never zero, so a holder keeps an optional one in eight bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct HeldEntry(NonZeroU64);

impl HeldEntry {
    /// The entry's number. A journal numbers what it holds upwards for as long as it lives, and
    /// uses no number twice.
    pub(super) fn number(self) -> u64 {
        self.0.get()
    }
}

/// The entries one holder holds, in the order it took them, kept so that a snapshot of them costs
/// two pointer copies whatever the holder holds.
///
/// The journal is a base, the entries it held when the base was built, and the groups of changes
/// made since, newest first. A snapshot shares both, so taking one copies nothing, and the holder's
/// later changes never reach a snapshot taken before them. Taking or releasing an entry records one
/// change, and the next snapshot commits every change recorded since the last one as one group,
/// which takes the list they were recorded in. Once the entries released since the base outnumber
/// the entries held, the snapshot rebuilds the base from what is held: a reader then walks at most
/// three entries or changes for each entry held, and a rebuild costs a constant amortized over the
/// releases that start it.
///
/// An entry is a view of what is held, never the holding itself: a journal keeps no
/// acknowledgement, so what it keeps alive changes no outcome.
#[derive(Debug)]
pub(super) struct HeldRowsJournal<E> {
    /// The identity the next held entry takes.
    next: u64,
    base: Option<Arc<JournalBase<E>>>,
    /// The groups of changes committed since the base was built, newest first.
    committed: Option<Arc<ChangeGroup<E>>>,
    /// The changes recorded since the last snapshot, oldest first, which the next one commits.
    pending: Vec<Change<E>>,
    held: usize,
    released_since_base: usize,
    line: Option<HeldLine>,
    pending_memory: Option<HeldBytes>,
}

impl<E> Default for HeldRowsJournal<E> {
    fn default() -> Self {
        Self {
            next: 1,
            base: None,
            committed: None,
            pending: Vec::new(),
            held: 0,
            released_since_base: 0,
            line: None,
            pending_memory: None,
        }
    }
}

/// A compacted journal base shared with the snapshots that have taken it.
#[derive(Debug)]
struct JournalBase<E> {
    entries: Vec<(HeldEntry, E)>,
    _private: Option<HeldBytes>,
}

/// The changes one snapshot committed, oldest first, and the groups committed before them.
#[derive(Debug)]
struct ChangeGroup<E> {
    changes: GroupChanges<E>,
    older: Option<Arc<ChangeGroup<E>>>,
    _private: Option<HeldBytes>,
}

/// The changes of one group. An event most often takes or releases one entry, and a group of one
/// change keeps it inline, so committing it allocates the group alone and the list the change was
/// recorded in keeps its room.
#[derive(Debug)]
enum GroupChanges<E> {
    One(Change<E>),
    Many(Vec<Change<E>>),
}

impl<E> GroupChanges<E> {
    fn as_slice(&self) -> &[Change<E>] {
        match self {
            Self::One(change) => std::slice::from_ref(change),
            Self::Many(changes) => changes,
        }
    }
}

#[derive(Debug)]
enum Change<E> {
    Held(HeldEntry, E),
    Released(HeldEntry),
}

impl<E> Drop for ChangeGroup<E> {
    /// Unlinks the older groups one at a time, so that dropping a long journal never recurses once
    /// per group.
    fn drop(&mut self) {
        let mut older = self.older.take();
        while let Some(group) = older {
            match Arc::try_unwrap(group) {
                Ok(mut group) => older = group.older.take(),
                // A snapshot or a later group still shares the rest, which it drops in turn.
                Err(_) => break,
            }
        }
    }
}

impl<E: Clone> HeldRowsJournal<E> {
    pub(super) fn counted(line: &HeldLine) -> Self {
        Self {
            line: Some(line.clone()),
            pending_memory: Some(line.hold(0)),
            ..Self::default()
        }
    }

    fn measure_pending(&mut self) {
        if let Some(memory) = &mut self.pending_memory {
            memory.resize(slots::<Change<E>>(self.pending.capacity()));
        }
    }

    /// Holds `entry` after every entry held so far.
    pub(super) fn hold(&mut self, entry: E) -> HeldEntry {
        let held =
            HeldEntry(NonZeroU64::new(self.next).assured("identities start at one and only grow"));
        self.next = self
            .next
            .checked_add(1)
            .assured("a holder takes fewer than 2^64 entries in its lifetime");
        self.pending.push(Change::Held(held, entry));
        self.measure_pending();
        self.held = self
            .held
            .checked_add(1)
            .assured("entries held in memory are fewer than usize::MAX");
        held
    }

    /// Releases `entry`, which this journal holds. Once nothing is held the journal starts again
    /// empty, so what the last entry shared is freed with it rather than at the next snapshot.
    pub(super) fn release(&mut self, entry: HeldEntry) {
        self.held = self
            .held
            .checked_sub(1)
            .assured("a holder releases only entries it holds");
        if self.held == 0 {
            self.clear();
            return;
        }
        self.pending.push(Change::Released(entry));
        self.measure_pending();
        self.released_since_base = self
            .released_since_base
            .checked_add(1)
            .assured("releases are fewer than usize::MAX");
    }

    /// Releases every entry held.
    pub(super) fn clear(&mut self) {
        self.base = None;
        self.committed = None;
        self.pending.clear();
        self.held = 0;
        self.released_since_base = 0;
    }

    /// Everything held now, which no later change of this journal reaches. Commits the changes
    /// recorded since the last snapshot as one group first.
    pub(super) fn snapshot(&mut self) -> HeldRowsSnapshot<E> {
        if self.held == 0 {
            // Releasing the last entry emptied the journal, so there is no change to commit.
            return HeldRowsSnapshot::default();
        }
        if !self.pending.is_empty() {
            let changes = match self.pending.len() {
                1 => GroupChanges::One(
                    self.pending
                        .pop()
                        .verified("the list was just found to hold one change"),
                ),
                _ => GroupChanges::Many(std::mem::take(&mut self.pending)),
            };
            let private = if let Some(line) = &self.line {
                let slots = match &changes {
                    GroupChanges::One(_) => 0,
                    GroupChanges::Many(changes) => slots::<Change<E>>(changes.capacity()),
                };
                Some(line.hold(shared_bytes::<ChangeGroup<E>>() + slots))
            } else {
                None
            };
            self.measure_pending();
            self.committed = Some(Arc::new(ChangeGroup {
                changes,
                older: self.committed.take(),
                _private: private,
            }));
            // Releases since the base at most the entries held leave a reader at most three entries
            // or changes to walk for each entry held: the base, the holds since it and as many
            // releases.
            if self.released_since_base > self.held {
                self.rebuild();
            }
        }
        HeldRowsSnapshot {
            base: self.base.clone(),
            committed: self.committed.clone(),
            held: self.held,
        }
    }

    /// The entries held now.
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.held
    }

    /// Rebuilds the base from the base and the committed groups, which hold every change.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "clones the entries this journal's own base and change groups hold, bounded \
                      by the entries held"
        )
    )]
    fn rebuild(&mut self) {
        let committed = HeldRowsSnapshot {
            base: self.base.clone(),
            committed: self.committed.clone(),
            held: self.held,
        };
        let held = committed.held_entries();
        self.base = if held.is_empty() {
            None
        } else {
            let entries: Vec<_> = held
                .into_iter()
                .map(|(id, entry)| (id, entry.clone()))
                .collect();
            let private = self.line.as_ref().map(|line| {
                line.hold(
                    shared_bytes::<JournalBase<E>>() + slots::<(HeldEntry, E)>(entries.capacity()),
                )
            });
            Some(Arc::new(JournalBase {
                entries,
                _private: private,
            }))
        };
        self.committed = None;
        self.released_since_base = 0;
    }
}

fn shared_bytes<T>() -> u64 {
    let bytes = crate::std_collection_memory::shared_allocation_bytes::<T>()
        .assured("a journal publication fits in memory");
    slots::<u8>(bytes)
}

/// The entries one journal held at one moment.
#[derive(Debug)]
pub(super) struct HeldRowsSnapshot<E> {
    base: Option<Arc<JournalBase<E>>>,
    committed: Option<Arc<ChangeGroup<E>>>,
    held: usize,
}

impl<E> Clone for HeldRowsSnapshot<E> {
    fn clone(&self) -> Self {
        Self {
            base: self.base.clone(),
            committed: self.committed.clone(),
            held: self.held,
        }
    }
}

impl<E> Default for HeldRowsSnapshot<E> {
    fn default() -> Self {
        Self {
            base: None,
            committed: None,
            held: 0,
        }
    }
}

impl<E> HeldRowsSnapshot<E> {
    /// How many entries were held.
    pub(super) fn len(&self) -> usize {
        self.held
    }

    pub(super) fn is_empty(&self) -> bool {
        self.held == 0
    }

    /// The entries held, in the order they were held.
    pub(super) fn entries(&self) -> Vec<&E> {
        let mut held = Vec::with_capacity(self.held);
        self.visit(|_, entry| held.push(entry));
        held.reverse();
        held
    }

    /// The entries held with their identities, in the order they were held.
    pub(super) fn held_entries(&self) -> Vec<(HeldEntry, &E)> {
        let mut held = Vec::with_capacity(self.held);
        self.visit(|id, entry| held.push((id, entry)));
        held.reverse();
        held
    }

    /// What listing the entries takes at most beside the snapshot, or nothing when that does not
    /// fit a `u64`. At most as many entries were released since the base as are held.
    pub(super) fn listing_bytes(&self) -> Option<u64> {
        let listed = self.held.checked_mul(size_of::<(HeldEntry, &E)>())?;
        let released = hash_table_peak(hash_set_bytes::<HeldEntry>(self.held)?)?;
        u64::try_from(listed).ok()?.checked_add(released)
    }

    /// Shows every entry held, the one held last first. Walks the changes made since the base once
    /// and the base once, and remembers only what was released since the base.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "walks this snapshot's own immutable base and change groups, bounded by the \
                      entries held and the releases since the base"
        )
    )]
    pub(super) fn visit<'a>(&'a self, mut show: impl FnMut(HeldEntry, &'a E)) {
        // An entry is released only after it was taken, so going back through the changes, from the
        // newest group and in each group from its newest change, meets a release before its entry.
        let mut released = HashSet::default();
        let mut group = self.committed.as_deref();
        while let Some(current) = group {
            for change in current.changes.as_slice().iter().rev() {
                match change {
                    Change::Released(id) => {
                        released.insert(*id);
                    }
                    Change::Held(id, entry) => {
                        if !released.contains(id) {
                            show(*id, entry);
                        }
                    }
                }
            }
            group = current.older.as_deref();
        }
        // Every entry of the base was taken before every entry of the changes.
        if let Some(base) = &self.base {
            for (id, entry) in base.entries.iter().rev() {
                if !released.contains(id) {
                    show(*id, entry);
                }
            }
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "held_rows_journal_tests.rs"]
mod tests;
