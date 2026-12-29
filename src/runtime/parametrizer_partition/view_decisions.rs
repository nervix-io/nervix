//! How a node's view of one partition tells the relay parts of its branches what the partition's
//! owner decided.
//!
//! Layer: data plane.
//!
//! - **Owns.** Monotonic relay-decision sequence numbering for view changes, notifying relay parts
//!   outside the partition's view lock so per-branch locks never nest beneath it, and handing over
//!   relay parts when a new service replaces an earlier one.
//! - **Depends on.** The partition service, its view, and the parts container each branch holds.
//! - **Must not know.** How a decision is made or reaches this node, or how a relay part runs.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use imbl::ordmap::DiffItem;
use nervix_interconnect::BranchTableStanding;

use super::*;

/// One change of a node's view: what it held before, what it holds since, and the monotonic
/// sequence assigned to that change while holding the view lock.
pub(super) struct ViewStep {
    pub(super) previous: StdArc<BranchTableView>,
    pub(super) next: StdArc<BranchTableView>,
    pub(super) sequence: u64,
    pub(super) should_tell: bool,
}

impl ViewStep {
    fn changed_nothing(&self) -> bool {
        StdArc::ptr_eq(&self.previous, &self.next)
    }

    fn standing_of(standing: BranchTableStanding) -> BranchStanding {
        match standing {
            BranchTableStanding::Living | BranchTableStanding::Released => BranchStanding::Held,
            BranchTableStanding::Draining => BranchStanding::Draining,
        }
    }

    /// Tell the relay parts of every branch this step changed what the owner decided about it at
    /// decision `self.sequence`. An entry leaves the view only when it holds no part, so nobody is
    /// left to tell about it.
    pub(super) fn tell_relay_parts(&self) {
        if !self.should_tell || self.changed_nothing() {
            return;
        }
        for change in self.previous.branches.diff(&self.next.branches) {
            let (removed, entry) = match change {
                DiffItem::Add(_, entry) => (false, entry),
                DiffItem::Update {
                    old: (_, old),
                    new: (_, entry),
                } => (old.is_decided() && !entry.is_decided(), entry),
                DiffItem::Remove(..) => continue,
            };
            match entry.decision() {
                Some(decision) => {
                    entry
                        .parts()
                        .follow_at(Self::standing_of(decision.standing), self.sequence);
                    entry.parts().end_earlier_at(self.sequence);
                }
                None if removed => {
                    entry
                        .parts()
                        .follow_at(BranchStanding::Ended, self.sequence);
                    entry.parts().end_earlier_at(self.sequence);
                }
                // A unit holds a lifetime the owner has not decided about.
                None => {}
            }
        }
    }

    /// Tell the relay parts of every branch this step changed, and also tell every branch the
    /// owner's complete table does not name that it ended.
    pub(super) fn tell_all_relay_parts(&self) {
        if !self.should_tell || self.changed_nothing() {
            return;
        }
        self.tell_relay_parts();
        if self.next.owner.is_some() {
            for entry in self.next.branches.held() {
                if !entry.is_decided() {
                    entry
                        .parts()
                        .follow_at(BranchStanding::Ended, self.sequence);
                    entry.parts().end_earlier_at(self.sequence);
                }
            }
        }
    }
}

impl ParametrizerPartitionService {
    /// Assigns the next monotonic relay-decision sequence while the caller holds `view_updates`.
    pub(super) fn next_relay_decision(&self) -> u64 {
        self.relay_decisions
            .fetch_add(1, Ordering::AcqRel)
            .checked_add(1)
            .assured("a partition decides about its branches fewer than 2^64 times")
    }

    /// Advances this service's relay-decision sequence strictly past `other` while the caller holds
    /// `view_updates`, so late notifications from a replaced service cannot overwrite this one.
    pub(super) fn advance_relay_decision_past(&self, other: u64) -> u64 {
        let mut current = self.relay_decisions.load(Ordering::Acquire);
        loop {
            let next = current
                .max(other)
                .checked_add(1)
                .assured("a partition decides about its branches fewer than 2^64 times");
            match self.relay_decisions.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return next,
                Err(actual) => current = actual,
            }
        }
    }

    /// Supersedes `replaced`, adopts any branch parts `replaced`'s view gained since this service
    /// was constructed, and notifies every adopted relay part outside the view locks.
    ///
    /// Acquires `replaced.view_updates` and `self.view_updates` sequentially, never concurrently,
    /// so rollback and forward replacement can never form a lock cycle.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a committed schedule installs or replaces each partition unit's service once"
        )
    )]
    pub(super) fn take_over_relay_parts_from(&self, replaced: &Self) {
        let (previous, replaced_seq) = {
            let _lock = replaced.view_updates.hold();
            replaced.supersede();
            (
                replaced.view.load_full(),
                replaced.relay_decisions.load(Ordering::Acquire),
            )
        };
        let (next, sequence) = {
            let _lock = self.view_updates.hold();
            self.superseded.store(false, Ordering::Release);
            let sequence = self.advance_relay_decision_past(replaced_seq);
            let current = self.view.load_full();
            let adopted = StdArc::new(BranchTableView::clone(&current).adopting_parts(&previous));
            self.view.store(adopted.clone());
            (adopted, sequence)
        };
        let step = ViewStep {
            previous,
            next,
            sequence,
            should_tell: true,
        };
        step.tell_all_relay_parts();
    }
}
