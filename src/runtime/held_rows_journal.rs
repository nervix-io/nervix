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

use ahash::HashSet;
use meticulous::OptionExt as _;
use nervix_primitives::sync::Arc;

/// Releases since the base was built that start a rebuild even when the holder holds fewer entries,
/// so a holder of a few entries rebuilds once per this many releases rather than on every one.
const REBUILD_SLACK: usize = 64;

/// The room for changes a journal keeps from one event to the next. An event that recorded more
/// gives its room back, so one large event, such as a sweep of timed-out records, leaves no lasting
/// allocation behind.
const PENDING_ROOM_KEPT: usize = 256;

/// Where a journal lists one entry it holds: entries are listed in the order they were held.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct HeldEntry(u64);

/// The entries one holder holds, in the order it took them, kept so that a snapshot of them costs
/// two pointer copies whatever the holder holds.
///
/// The journal is a base, the entries it held when the base was built, and the groups of changes
/// made since, newest first. A snapshot shares both, so taking one copies nothing, and the holder's
/// later changes never reach a snapshot taken before them. Taking or releasing an entry records one
/// change, and the next snapshot commits every change recorded since the last one as one group: a
/// holder that changes many entries in one event, as a correlator does, allocates once for all of
/// them. Once the releases since the base reach the larger of [`REBUILD_SLACK`] and the entries
/// held, the snapshot rebuilds the base from what is held: the changes a reader walks stay
/// proportional to what is held, and a rebuild costs a constant amortized over the releases that
/// start it.
///
/// An entry is a view of what is held, never the holding itself: a journal keeps no
/// acknowledgement, so what it keeps alive changes no outcome.
#[derive(Debug)]
pub(super) struct HeldRowsJournal<E> {
    /// The identity the next held entry takes.
    next: u64,
    base: Option<Arc<[(HeldEntry, E)]>>,
    /// The groups of changes committed since the base was built, newest first.
    committed: Option<Arc<ChangeGroup<E>>>,
    /// The changes recorded since the last snapshot, oldest first, which the next one commits.
    pending: Vec<Change<E>>,
    held: usize,
    released_since_base: usize,
}

impl<E> Default for HeldRowsJournal<E> {
    fn default() -> Self {
        Self {
            next: 0,
            base: None,
            committed: None,
            pending: Vec::new(),
            held: 0,
            released_since_base: 0,
        }
    }
}

/// The changes one snapshot committed, oldest first, and the groups committed before them.
#[derive(Debug)]
struct ChangeGroup<E> {
    changes: Vec<Change<E>>,
    older: Option<Arc<ChangeGroup<E>>>,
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
    /// Holds `entry` after every entry held so far.
    pub(super) fn hold(&mut self, entry: E) -> HeldEntry {
        let held = HeldEntry(self.next);
        self.next = self
            .next
            .checked_add(1)
            .assured("a holder takes fewer than 2^64 entries in its lifetime");
        self.pending.push(Change::Held(held, entry));
        self.held = self
            .held
            .checked_add(1)
            .assured("entries held in memory are fewer than usize::MAX");
        held
    }

    /// Releases `entry`, which this journal holds.
    pub(super) fn release(&mut self, entry: HeldEntry) {
        self.pending.push(Change::Released(entry));
        self.held = self
            .held
            .checked_sub(1)
            .assured("a holder releases only entries it holds");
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
        if !self.pending.is_empty() {
            // The group takes exactly the changes recorded, and the room they were recorded in stays
            // for the next event's changes.
            let changes = self.pending.drain(..).collect::<Vec<_>>();
            if self.pending.capacity() > PENDING_ROOM_KEPT {
                self.pending = Vec::new();
            }
            self.committed = Some(Arc::new(ChangeGroup {
                changes,
                older: self.committed.take(),
            }));
            if self.released_since_base >= REBUILD_SLACK.max(self.held) {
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
    fn rebuild(&mut self) {
        if self.held == 0 {
            // Everything held was released: the rebuilt base holds nothing, whatever the changes.
            self.base = None;
            self.committed = None;
            self.released_since_base = 0;
            return;
        }
        let committed = HeldRowsSnapshot {
            base: self.base.clone(),
            committed: self.committed.clone(),
            held: self.held,
        };
        let held = committed.held_entries();
        self.base = if held.is_empty() {
            None
        } else {
            Some(
                held.into_iter()
                    .map(|(id, entry)| (id, entry.clone()))
                    .collect(),
            )
        };
        self.committed = None;
        self.released_since_base = 0;
    }
}

/// The entries one journal held at one moment.
#[derive(Debug)]
pub(super) struct HeldRowsSnapshot<E> {
    base: Option<Arc<[(HeldEntry, E)]>>,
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
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.held
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.held == 0
    }

    /// The entries held, in the order they were held. Walks the base once and the changes made
    /// since it once.
    pub(super) fn entries(&self) -> Vec<&E> {
        self.held_entries()
            .into_iter()
            .map(|(_, entry)| entry)
            .collect()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "walks this snapshot's own immutable base and change groups, bounded by the \
                      entries held and the releases since the base"
        )
    )]
    fn held_entries(&self) -> Vec<(HeldEntry, &E)> {
        let mut released = HashSet::default();
        // What was taken since the base, newest first: the groups newest first, and each group's
        // changes from its newest.
        let mut taken = Vec::new();
        let mut group = self.committed.as_deref();
        while let Some(current) = group {
            for change in current.changes.iter().rev() {
                match change {
                    Change::Held(id, entry) => taken.push((*id, entry)),
                    Change::Released(id) => {
                        released.insert(*id);
                    }
                }
            }
            group = current.older.as_deref();
        }
        // Every entry taken since the base was built comes after every entry of the base, so the
        // base, then what was taken since in the order it was taken, is the order of holding.
        let mut held = Vec::with_capacity(self.held);
        if let Some(base) = &self.base {
            for (id, entry) in base.iter() {
                if !released.contains(id) {
                    held.push((*id, entry));
                }
            }
        }
        for (id, entry) in taken.into_iter().rev() {
            if !released.contains(&id) {
                held.push((id, entry));
            }
        }
        held
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "held_rows_journal_tests.rs"]
mod tests;
