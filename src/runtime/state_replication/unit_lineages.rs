//! The checkpoint histories a node keeps of each scheduled unit.
//!
//! Layer: data plane.
//! - **Owns.** Which history a unit's committed owner has, which one this node's own run of the
//!   unit forms its state in, how both follow a newly committed schedule, and whether that
//!   schedule took the unit from the run.
//! - **Depends on.** The history handles state placements carry.
//! - **Must not know.** How a schedule is read, how a checkpoint is stored, held or offered, or
//!   Plexus.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_models::CheckpointLineage;

use super::CheckpointLineageHandle;

/// The two histories a node keeps of one unit.
///
/// A node learns that another node owns its unit, or that none does, before it stops its own run of
/// it. What the run still saves was formed in its own time as owner, and has to say so: a node that
/// then keeps the copy of the unit compares what it stored itself with what the new owner sends, and
/// takes the one of the later history. So the history of the committed owner goes on without the
/// run's.
///
/// While the node runs the unit both are one history behind one handle.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct UnitLineages {
    /// The history of the unit's committed owner, which published assignments, replicas and reads
    /// name. It is absent while the schedule keeps the unit without a node for it.
    committed_owner: Option<CheckpointLineageHandle>,
    /// The history this node's latest run of the unit forms its state in. A node that has not run
    /// the unit since it learned of it forms no state in it.
    local_run: CheckpointLineageHandle,
}

/// Which of a unit's histories a state placement names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum UnitHistory {
    CommittedOwner,
    LocalRun,
}

/// What a committed schedule makes of this node's run of one unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum UnitRun {
    /// This node owned the unit and owns it still, in a later history. Its run goes on, and
    /// carries everything it holds along.
    Continues,
    /// This node runs the unit from this schedule on. What it kept of an earlier run or of another
    /// owner stays in the history it was formed in. A unit that runs on every node begins with
    /// each of its histories, because the owner they are committed for is only one of its nodes.
    Begins,
    /// Another node runs the unit. A run this node has not stopped yet stays in its own history.
    Elsewhere,
}

impl From<CheckpointLineageHandle> for UnitLineages {
    fn from(lineage: CheckpointLineageHandle) -> Self {
        Self {
            committed_owner: Some(lineage.clone()),
            local_run: lineage,
        }
    }
}

impl From<CheckpointLineage> for UnitLineages {
    fn from(lineage: CheckpointLineage) -> Self {
        CheckpointLineageHandle::from(lineage).into()
    }
}

impl UnitLineages {
    /// The handle of `history`. A unit that no node owns has none of a committed owner.
    pub(super) fn of(&self, history: UnitHistory) -> Option<&CheckpointLineageHandle> {
        match history {
            UnitHistory::CommittedOwner => self.committed_owner.as_ref(),
            UnitHistory::LocalRun => Some(&self.local_run),
        }
    }

    /// Follow a schedule that commits `lineage` for the unit's owner and makes `run` of this node's
    /// run of the unit.
    pub(super) fn follow(&mut self, lineage: CheckpointLineage, run: UnitRun) {
        if run == UnitRun::Continues {
            self.local_run.store(lineage);
            self.committed_owner = Some(self.local_run.clone());
            return;
        }
        // A handle an earlier run or a former owner's copy holds keeps naming their history.
        let committed_owner = match &self.committed_owner {
            Some(owner) if owner.current() == lineage => owner.clone(),
            _ => lineage.into(),
        };
        if run == UnitRun::Begins {
            self.local_run = committed_owner.clone();
        }
        self.committed_owner = Some(committed_owner);
    }

    /// Follow a schedule that keeps the unit but has no node for it. A run this node has not
    /// stopped yet stays in its own history.
    pub(super) fn follow_no_owner(&mut self) {
        self.committed_owner = None;
    }

    /// Whether the last schedule took the unit from this node's run of it, which goes on here until
    /// the node stops it: another node owns the unit now, or none does.
    ///
    /// The unit's replicas follow that schedule, so they confirm nothing more to the run.
    pub(in crate::runtime) fn run_lost_unit(&self) -> bool {
        match &self.committed_owner {
            Some(owner) => self.local_run.current() != owner.current(),
            None => true,
        }
    }
}

#[cfg(test)]
mod tests {
    use meticulous::OptionExt as _;

    use super::*;

    const FIRST: CheckpointLineage = CheckpointLineage::new(10);
    const SECOND: CheckpointLineage = CheckpointLineage::new(11);
    const THIRD: CheckpointLineage = CheckpointLineage::new(12);

    /// The histories a unit with a committed owner is in: that owner's, and that of this node's run.
    fn histories(unit: &UnitLineages) -> (CheckpointLineage, CheckpointLineage) {
        let committed_owner = unit
            .committed_owner
            .as_ref()
            .assured("the last schedule named an owner");
        (committed_owner.current(), unit.local_run.current())
    }

    #[test]
    fn a_run_whose_unit_another_node_took_over_stays_in_its_own_history() {
        let mut unit = UnitLineages::from(FIRST);
        let held_by_the_run = unit.local_run.clone();

        unit.follow(SECOND, UnitRun::Elsewhere);
        assert_eq!(histories(&unit), (SECOND, FIRST));

        // Another owner after that one changes nothing for the run either.
        unit.follow(THIRD, UnitRun::Elsewhere);
        assert_eq!(histories(&unit), (THIRD, FIRST));
        assert_eq!(held_by_the_run.current(), FIRST);
    }

    #[test]
    fn a_run_whose_owner_stays_follows_each_later_history() {
        let mut unit = UnitLineages::from(FIRST);
        let held_by_the_run = unit.local_run.clone();

        unit.follow(SECOND, UnitRun::Continues);
        assert_eq!(histories(&unit), (SECOND, SECOND));
        assert_eq!(held_by_the_run.current(), SECOND);

        unit.follow(THIRD, UnitRun::Continues);
        assert_eq!(histories(&unit), (THIRD, THIRD));
        assert_eq!(held_by_the_run.current(), THIRD);
    }

    #[test]
    fn a_run_that_begins_again_leaves_the_earlier_one_in_its_history() {
        let mut unit = UnitLineages::from(FIRST);
        let held_by_the_first_run = unit.local_run.clone();
        unit.follow(SECOND, UnitRun::Elsewhere);

        unit.follow(THIRD, UnitRun::Begins);
        assert_eq!(histories(&unit), (THIRD, THIRD));
        assert_eq!(held_by_the_first_run.current(), FIRST);
    }

    #[test]
    fn a_run_put_back_after_its_unit_was_lost_takes_its_state_along_once_its_node_owns_it_again() {
        let to_another_node: fn(&mut UnitLineages) = |unit| unit.follow(SECOND, UnitRun::Elsewhere);
        for take_away in [to_another_node, UnitLineages::follow_no_owner] {
            let mut unit = UnitLineages::from(FIRST);
            let held_by_the_run = unit.local_run.clone();
            // The schedule that took the unit away could not be applied, so the run went on.
            take_away(&mut unit);
            assert_eq!(held_by_the_run.current(), FIRST);

            unit.follow(THIRD, UnitRun::Continues);
            assert_eq!(histories(&unit), (THIRD, THIRD));
            assert_eq!(held_by_the_run.current(), THIRD);
        }
    }

    #[test]
    fn a_run_lost_its_unit_only_while_its_node_does_not_own_it() {
        let mut unit = UnitLineages::from(FIRST);
        assert!(!unit.run_lost_unit());
        unit.follow(SECOND, UnitRun::Continues);
        assert!(!unit.run_lost_unit(), "its node still owns the unit");

        for owned_again in [UnitRun::Continues, UnitRun::Begins] {
            let mut unit = UnitLineages::from(FIRST);
            unit.follow_no_owner();
            assert!(unit.run_lost_unit(), "no node owns the unit");
            unit.follow(SECOND, UnitRun::Elsewhere);
            assert!(unit.run_lost_unit(), "another node owns the unit");
            unit.follow(THIRD, owned_again);
            assert!(
                !unit.run_lost_unit(),
                "after a schedule that gave the unit back: {owned_again:?}"
            );
        }
    }

    #[test]
    fn a_schedule_that_leaves_the_owner_in_its_history_moves_no_handle() {
        for run in [UnitRun::Begins, UnitRun::Elsewhere] {
            let mut unit = UnitLineages::from(FIRST);
            let held = unit.local_run.clone();

            unit.follow(FIRST, run);
            // A later history of the same owner still reaches every holder of the handle.
            unit.follow(SECOND, UnitRun::Continues);
            assert_eq!(held.current(), SECOND, "after a schedule that {run:?}");
        }
    }
}
