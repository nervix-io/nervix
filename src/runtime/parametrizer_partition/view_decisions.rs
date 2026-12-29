//! How a node's view of one partition takes in what the partition's owner decided.
//!
//! Layer: data plane.
//!
//! - **Owns.** The one order in which a view takes the owner's decisions and complete tables in,
//!   telling the relay parts of the branches each of them is about, and the hand-over of the parts
//!   from one service of the partition to the next.
//! - **Depends on.** The partition service, its view and the parts each branch holds.
//! - **Must not know.** How a decision is made or reaches this node, or how a relay part runs.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use imbl::ordmap::DiffItem;

use super::*;

/// One change of a node's view: what it held before, and what it holds since.
struct ViewStep {
    previous: StdArc<BranchTableView>,
    next: StdArc<BranchTableView>,
}

impl ViewStep {
    fn changed_nothing(&self) -> bool {
        StdArc::ptr_eq(&self.previous, &self.next)
    }

    /// Count this step in `decisions`, the number of decisions that changed the view.
    fn count_in(&self, decisions: &mut u64) {
        if self.changed_nothing() {
            return;
        }
        *decisions = decisions
            .checked_add(1)
            .assured("a partition decides about its branches fewer than 2^64 times");
    }

    /// Tell the relay parts of every branch this step changed what the owner decided about it at
    /// decision `sequence`. An entry leaves the view only when it holds no part, so nobody is left
    /// to tell about it.
    fn tell_relay_parts(&self, sequence: u64) {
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
                    entry.parts().follow_at(
                        if decision.draining {
                            BranchStanding::Draining
                        } else {
                            BranchStanding::Held
                        },
                        sequence,
                    );
                    entry.parts().end_earlier_at(sequence);
                }
                None if removed => {
                    entry.parts().follow_at(BranchStanding::Ended, sequence);
                    entry.parts().end_earlier_at(sequence);
                }
                // A unit holds a lifetime the owner has not decided about.
                None => {}
            }
        }
    }

    /// Tell the relay parts of every branch the owner's complete table does not name that it
    /// ended at decision `sequence`. A lifetime that a unit here claims meanwhile is told again by
    /// its decision, which reaches this node before any of the branch's batches do.
    fn tell_unnamed_relay_parts(&self, sequence: u64) {
        if self.changed_nothing() {
            return;
        }
        for entry in self.next.branches.held() {
            if !entry.is_decided() {
                entry.parts().follow_at(BranchStanding::Ended, sequence);
                entry.parts().end_earlier_at(sequence);
            }
        }
    }
}

impl ParametrizerPartitionService {
    /// Take one decision of the owner into the view, and tell the relay parts of the branches it is
    /// about outside the deciding lock so per-branch locks never nest beneath it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the owner's decisions share one monotonic order",
            key = "one partition unit's service on this node",
            bound = "one published decision at a time; the guard never crosses an await"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "one synchronous computation of the partition's next view")
    )]
    pub(super) fn decide(
        &self,
        next: impl Fn(&StdArc<BranchTableView>) -> StdArc<BranchTableView>,
    ) {
        let (step, sequence, tell) = {
            let mut decisions = self.deciding.lock();
            let step = self.change_view(next);
            step.count_in(&mut decisions);
            // The parts now belong to the newer service's view, whose own decisions they hear.
            let tell = !step.changed_nothing() && !self.is_superseded();
            (step, *decisions, tell)
        };
        if tell {
            step.tell_relay_parts(sequence);
        }
    }

    /// Take the owner's complete table into the view, which also ends every branch it does not
    /// name.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the owner's decisions share one monotonic order",
            key = "one partition unit's service on this node",
            bound = "one published table at a time; the guard never crosses an await"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "one synchronous computation of the partition's next view")
    )]
    fn decide_all(&self, next: impl Fn(&StdArc<BranchTableView>) -> StdArc<BranchTableView>) {
        let (step, sequence, tell) = {
            let mut decisions = self.deciding.lock();
            self.decide_all_while_locked(&mut decisions, next)
        };
        if tell {
            step.tell_relay_parts(sequence);
            step.tell_unnamed_relay_parts(sequence);
        }
    }

    /// [`Self::decide_all`], for a caller that holds `deciding`. The caller notifies the relay
    /// parts after releasing `deciding`.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "one synchronous computation of the partition's next view")
    )]
    fn decide_all_while_locked(
        &self,
        decisions: &mut u64,
        next: impl Fn(&StdArc<BranchTableView>) -> StdArc<BranchTableView>,
    ) -> (ViewStep, u64, bool) {
        let step = self.change_view(next);
        step.count_in(decisions);
        let tell = !step.changed_nothing() && !self.is_superseded();
        (step, *decisions, tell)
    }

    /// How many decisions of the owner changed this view so far.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a table that is about to be fetched notes which decisions came before it",
            key = "one partition unit's service on this node",
            bound = "one read of a number; the guard never crosses an await"
        )
    )]
    pub(super) fn decisions_taken(&self) -> u64 {
        *self.deciding.lock()
    }

    /// Take the complete table that was fetched since `decisions` decisions had changed this view,
    /// whatever revision the view holds. Returns whether the view took it: later news that arrived
    /// while the table was fetched stays.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the owner's decisions share one monotonic order",
            key = "one partition unit's service on this node",
            bound = "one fetched table at a time; the guard never crosses an await"
        )
    )]
    pub(super) fn take_fetched_table(&self, table: &BranchTableView, decisions: u64) -> bool {
        let (step, sequence, tell) = {
            let mut taken = self.deciding.lock();
            if *taken != decisions {
                return false;
            }
            self.decide_all_while_locked(&mut taken, |current| {
                StdArc::new(table.clone().in_place_of(current))
            })
        };
        if tell {
            step.tell_relay_parts(sequence);
            step.tell_unnamed_relay_parts(sequence);
        }
        true
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "an entry leaves the view only while no part can enter its container",
            key = "one partition unit's service on this node",
            bound = "one synchronous change of the view at a time; the guard never crosses an \
                     await"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "one synchronous computation of the partition's next view")
    )]
    fn change_view(
        &self,
        next: impl Fn(&StdArc<BranchTableView>) -> StdArc<BranchTableView>,
    ) -> ViewStep {
        let _structure = self.structure.lock();
        let previous = self.view.rcu(next);
        ViewStep {
            previous,
            next: self.view.load_full(),
        }
    }

    /// Put the complete table `view` in the place of this node's view, unless that is a later one
    /// of the same owner. Returns whether it did. The caller announces the view.
    pub(super) fn replace_view(&self, view: BranchTableView) -> bool {
        let view = StdArc::new(view);
        let taken = std::cell::Cell::new(true);
        self.decide_all(|current| {
            // As for a change, the answer must describe the final attempt.
            taken.set(current.owner != view.owner || current.version <= view.version);
            if !taken.get() {
                current.clone()
            } else {
                StdArc::new(BranchTableView::clone(&view).in_place_of(current))
            }
        });
        taken.get()
    }

    /// Bring the view of the owner's own node to the owner's table after the view missed a change.
    /// The branches the view did not show until now count as created, as they do when their own
    /// change reaches it.
    pub(super) fn replace_from_owner(&self, owner: &ParametrizerPartition) {
        let missed = self.view.load_full();
        let created = owner
            .table
            .branches
            .iter()
            .filter(|(key, entry)| {
                missed.entry(key).map(|held| held.incarnation) != Some(entry.incarnation)
            })
            .count();
        self.replace_view(BranchTableView::of_table(
            &owner.table,
            self.scheduled_owner.clone(),
        ));
        self.announce_view();
        self.count_created(created);
    }

    /// Make this service the installed one of its partition unit, which `publish` does, in place of
    /// `replaced`. That is a new service, or the previous one coming back after a schedule failed
    /// to apply. It takes over the parts the other one's view gained since one of them was made
    /// from the other, and tells every relay part what its own table says about the branch. Nobody
    /// can bind to a part of either service meanwhile.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a committed schedule installs or replaces each partition unit's service once"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the installation's one synchronous publication of the service")
    )]
    pub(super) fn begin(&self, replaced: Option<&Self>, publish: impl FnOnce()) {
        let (previous, sequence) = {
            let mut decisions = self.deciding.lock();
            self.superseded.store(false, Ordering::Release);
            match replaced {
                Some(replaced) => {
                    // Advance past the replaced service's last decision sequence so any late
                    // notification from it cannot overwrite what this service tells its parts.
                    let replaced_decisions = replaced.deciding.lock();
                    let next = (*replaced_decisions)
                        .max(*decisions)
                        .checked_add(1)
                        .assured("a partition decides about its branches fewer than 2^64 times");
                    *decisions = next;
                    let _replaced_structure = replaced.structure.lock();
                    let _structure = self.structure.lock();
                    let previous = replaced.view.load_full();
                    self.view.rcu(|current| {
                        StdArc::new(BranchTableView::clone(current).adopting_parts(&previous))
                    });
                    publish();
                    replaced.supersede();
                    (previous, next)
                }
                None => {
                    let next = (*decisions)
                        .checked_add(1)
                        .assured("a partition decides about its branches fewer than 2^64 times");
                    *decisions = next;
                    publish();
                    (
                        StdArc::new(BranchTableView::empty(self.view.load().order().clone())),
                        next,
                    )
                }
            }
        };
        let step = ViewStep {
            previous,
            next: self.view.load_full(),
        };
        step.tell_relay_parts(sequence);
        if step.next.owner.is_some() {
            step.tell_unnamed_relay_parts(sequence);
        }
    }
}
