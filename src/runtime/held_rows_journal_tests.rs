//! The journal of held entries against a plain list of what is held.
//!
//! Layer: test harness.
//! - **Owns.** Deterministic sequences of holds, releases, clears and snapshots, each compared with
//!   the list of entries a holder holds.
//! - **Depends on.** The production journal and its snapshots.
//! - **Must not know.** Processors or inspections.

use meticulous::ResultExt as _;

use super::*;

/// A journal and the list of what it holds, kept side by side.
#[derive(Default)]
struct Holder {
    journal: HeldRowsJournal<u64>,
    held: Vec<(HeldEntry, u64)>,
}

impl Holder {
    fn hold(&mut self, value: u64) {
        let entry = self.journal.hold(value);
        self.held.push((entry, value));
    }

    /// Releases the entry at `position` of what is held.
    fn release(&mut self, position: usize) {
        let (entry, _) = self.held.remove(position);
        self.journal.release(entry);
    }

    fn clear(&mut self) {
        self.journal.clear();
        self.held.clear();
    }

    fn values(&self) -> Vec<u64> {
        self.held.iter().map(|(_, value)| *value).collect()
    }

    /// A snapshot of the journal and the values it must hold forever after.
    fn snapshot(&mut self) -> (HeldRowsSnapshot<u64>, Vec<u64>) {
        (self.journal.snapshot(), self.values())
    }
}

fn values(snapshot: &HeldRowsSnapshot<u64>) -> Vec<u64> {
    let values = snapshot.entries().into_iter().copied().collect::<Vec<_>>();
    assert_eq!(
        values.len(),
        snapshot.len(),
        "a snapshot counts what it lists"
    );
    values
}

#[test]
fn a_snapshot_lists_what_was_held_in_the_order_it_was_held() {
    let mut holder = Holder::default();
    for value in 0..5 {
        holder.hold(value);
    }
    holder.release(1);
    holder.release(2);
    holder.hold(5);
    let (snapshot, expected) = holder.snapshot();
    assert_eq!(values(&snapshot), expected);
    assert_eq!(expected, vec![0, 2, 4, 5]);
    assert_eq!(holder.journal.len(), 4);
}

#[test]
fn later_holds_releases_clears_and_rebuilds_never_reach_an_earlier_snapshot() {
    let mut holder = Holder::default();
    let mut snapshots = Vec::new();
    // Enough releases to rebuild the base several times, interleaved with holds, a clear, and a
    // snapshot after every change.
    for round in 0..4_u64 {
        for value in 0..200 {
            holder.hold(round * 1_000 + value);
            snapshots.push(holder.snapshot());
        }
        for step in 0..150 {
            // Release from the front, the middle and the back in turn.
            let position = match step % 3 {
                0 => 0,
                1 => holder.held.len() / 2,
                _ => holder.held.len() - 1,
            };
            holder.release(position);
            snapshots.push(holder.snapshot());
        }
        if round == 2 {
            holder.clear();
            snapshots.push(holder.snapshot());
        }
    }
    for (snapshot, expected) in &snapshots {
        assert_eq!(&values(snapshot), expected);
    }
    let (snapshot, expected) = holder.snapshot();
    assert_eq!(values(&snapshot), expected);
}

#[test]
fn releasing_every_entry_leaves_nothing_held_and_holding_again_starts_after_it() {
    let mut holder = Holder::default();
    let entries = u64::try_from(REBUILD_SLACK * 3).assured("the slack is a small count");
    for value in 0..entries {
        holder.hold(value);
    }
    while !holder.held.is_empty() {
        holder.release(0);
    }
    let (snapshot, expected) = holder.snapshot();
    assert!(snapshot.is_empty());
    assert_eq!(values(&snapshot), expected);
    holder.hold(7);
    holder.hold(8);
    assert_eq!(values(&holder.journal.snapshot()), vec![7, 8]);
}

#[test]
fn a_holder_of_few_entries_keeps_its_changes_bounded_by_the_rebuild_slack() {
    let mut holder = Holder::default();
    for value in 0..10_000 {
        holder.hold(value);
        holder.release(0);
        // The branch task takes a snapshot as each event begins, which commits the changes since.
        drop(holder.journal.snapshot());
        let mut changes = 0_usize;
        let mut group = holder.journal.committed.as_deref();
        while let Some(current) = group {
            changes += current.changes.len();
            group = current.older.as_deref();
        }
        assert!(
            changes <= 2 * REBUILD_SLACK,
            "a holder holding one entry at a time walks at most {} changes, walked {changes}",
            2 * REBUILD_SLACK
        );
    }
    assert!(holder.journal.snapshot().is_empty());
}

#[test]
fn changes_between_two_snapshots_commit_as_one_group() {
    let mut holder = Holder::default();
    for value in 0..10 {
        holder.hold(value);
    }
    holder.release(3);
    let (snapshot, expected) = holder.snapshot();
    assert_eq!(values(&snapshot), expected);
    let group = holder
        .journal
        .committed
        .as_deref()
        .assured("the snapshot committed the changes since the last one");
    assert_eq!(
        group.changes.len(),
        11,
        "ten holds and one release form one group"
    );
    assert!(
        group.older.is_none(),
        "the first snapshot commits the first group"
    );
    let (again, expected) = holder.snapshot();
    assert_eq!(values(&again), expected);
    assert!(
        holder
            .journal
            .committed
            .as_deref()
            .is_some_and(|group| group.older.is_none()),
        "a snapshot with nothing to commit adds no group"
    );
}

#[test]
fn dropping_a_long_journal_and_its_snapshots_does_not_recurse_per_change() {
    // One snapshot after each hold commits one group for each, the longest chain a journal builds.
    let mut journal = HeldRowsJournal::default();
    for value in 0..500_000_u64 {
        journal.hold(value);
        drop(journal.snapshot());
    }
    let snapshot = journal.snapshot();
    drop(journal);
    assert_eq!(snapshot.len(), 500_000);
    drop(snapshot);
}

#[test]
fn a_small_event_keeps_its_room_for_the_next_and_a_large_one_gives_it_back() {
    let mut journal = HeldRowsJournal::default();
    for value in 0..10_u64 {
        journal.hold(value);
    }
    drop(journal.snapshot());
    assert!(
        journal.pending.capacity() >= 10,
        "the room ten changes took stays for the next event"
    );
    for value in 0..1_000_u64 {
        journal.hold(value);
    }
    drop(journal.snapshot());
    assert!(
        journal.pending.capacity() <= PENDING_ROOM_KEPT,
        "one large event leaves no lasting room behind"
    );
    assert_eq!(journal.snapshot().len(), 1_010);
}

#[test]
fn releasing_everything_held_rebuilds_to_nothing_without_walking_the_changes() {
    let mut holder = Holder::default();
    for value in 0..100 {
        holder.hold(value);
    }
    drop(holder.journal.snapshot());
    while !holder.held.is_empty() {
        holder.release(0);
    }
    let (snapshot, expected) = holder.snapshot();
    assert!(expected.is_empty());
    assert!(snapshot.is_empty());
    assert!(holder.journal.base.is_none() && holder.journal.committed.is_none());
    holder.hold(7);
    let (snapshot, expected) = holder.snapshot();
    assert_eq!(values(&snapshot), expected);
}
