//! What becomes of a processor unit and of the state it keeps, as the unit's branches need to know.
//!
//! Layer: data plane.
//! - **Owns.** The courses a unit can be on, the publication that takes a course from the unit's
//!   handle to its branches, and which changes of it a branch waits for.
//! - **Depends on.** The vocabulary's kinds, and which of them start results as time passes.
//! - **Must not know.** Which change a unit is part of, who decided it, or what a processor does with
//!   a course.
//!
//! Whoever ends or pauses a unit publishes a fact about it. What the fact means for a row that is
//! held or a result that falls due, the unit's processor decides for its kind.
//!
//! The publication is a watch channel, whose lock orders it with the unit's work: a branch counts
//! what it is about to do before it reads the course, and a node reads that count after it published
//! one. So either the branch acts on the new course, or the node finds its work.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "carries a unit's course to its branches")
)]

use nervix_models::ModelKind;
use nervix_primitives::sync::watch;

/// What becomes of a processor unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum UnitCourse {
    /// The unit runs on.
    RunsOn,
    /// The unit rests until its domain runs on. If a rebuild of the domain ends it meanwhile, the
    /// unit that follows it on this node goes on from its state, and the relays end with it.
    Rests,
    /// A change replaces the unit in place: another task goes on from its state on this node as soon
    /// as this one ended, and the relays run on.
    Replaced,
    /// A move takes the unit to another node, whose task goes on from a copy of its state.
    HandedOver,
    /// Nothing goes on from the unit's state, because a change drops the unit or keeps its state
    /// under another identity. For a reorderer it ends the key its rows were admitted under: each
    /// branch releases the rows it holds, in the order of that key, as soon as it sees the end or, at
    /// the latest, as it stops, and every row that reaches it afterwards with its own batch.
    Ends,
}

impl UnitCourse {
    /// The course of a unit of `kind` while its domain rests. Only a unit that starts results as time
    /// passes has anything to leave, so no other unit's branches are told.
    pub(in crate::runtime) fn at_rest(kind: ModelKind) -> Self {
        if kind.starts_results_in_time() {
            Self::Rests
        } else {
            Self::RunsOn
        }
    }

    /// Tells every branch of the unit whose handle holds `unit`. Publishes only a course the unit is
    /// not on already, so a repeated one wakes no branch.
    pub(in crate::runtime) fn publish(self, unit: &watch::Sender<Self>) {
        unit.send_if_modified(|course| {
            let changed = *course != self;
            *course = self;
            changed
        });
    }

    /// The course the unit is on, as a branch reads it when it acts.
    pub(in crate::runtime) fn current(unit: &watch::Receiver<Self>) -> Self {
        *unit.borrow()
    }

    /// The course the unit is on, marked as seen, so the branch wakes only for a later one.
    pub(in crate::runtime) fn observe(unit: &mut watch::Receiver<Self>) -> Self {
        *unit.borrow_and_update()
    }
}

/// The course of its unit, as one branch follows it.
///
/// A reorderer releases the rows it holds as soon as their key ends, so its branch waits for every
/// change. Any other branch reads the course as it acts, and waits for a change only while its unit
/// does not run on, when results it leaves can become its own again.
pub(in crate::runtime) struct BranchCourse {
    unit: watch::Receiver<UnitCourse>,
    /// The course the branch read last.
    latest: UnitCourse,
    /// Whether the unit's handle can still publish a change. A context without a unit, as a test
    /// builds, has no publisher, and its course never changes.
    is_published: bool,
    waits_for_every_change: bool,
}

impl BranchCourse {
    /// The course a branch of a unit of `kind` follows, whose handle publishes it to `unit`.
    pub(in crate::runtime) fn follow(
        mut unit: watch::Receiver<UnitCourse>,
        kind: ModelKind,
    ) -> Self {
        let latest = UnitCourse::observe(&mut unit);
        Self {
            unit,
            latest,
            is_published: true,
            waits_for_every_change: kind == ModelKind::Reorderer,
        }
    }

    /// The course the branch read last.
    pub(in crate::runtime) fn latest(&self) -> UnitCourse {
        self.latest
    }

    /// Reads the course the unit is on now, as the branch does when it acts. A change it finds still
    /// wakes a branch that waits for one.
    pub(in crate::runtime) fn read(&mut self) -> UnitCourse {
        self.latest = UnitCourse::current(&self.unit);
        self.latest
    }

    /// Whether the branch waits for the next change beside its other events.
    pub(in crate::runtime) fn awaits_change(&self) -> bool {
        self.is_published && (self.waits_for_every_change || self.latest != UnitCourse::RunsOn)
    }

    /// Waits for the next change and reads it, or answers nothing once no change can come any more.
    pub(in crate::runtime) async fn changed(&mut self) -> Option<UnitCourse> {
        if self.unit.changed().await.is_err() {
            self.is_published = false;
            return None;
        }
        self.latest = UnitCourse::observe(&mut self.unit);
        Some(self.latest)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use futures_util::FutureExt as _;
    use meticulous::OptionExt as _;

    use super::*;

    /// Only a reorderer has something to do for a change while its unit runs on. Any other branch
    /// would wake for nothing, so it waits only once it may have left a result.
    #[nervix_primitives::test]
    async fn a_branch_waits_for_the_changes_it_acts_on() {
        for (kind, waits_while_its_unit_runs_on) in [
            (ModelKind::Reorderer, true),
            (ModelKind::WindowProcessor, false),
            (ModelKind::Correlator, false),
        ] {
            let (unit, course) = watch::channel(UnitCourse::RunsOn);
            let mut course = BranchCourse::follow(course, kind);
            assert_eq!(
                course.awaits_change(),
                waits_while_its_unit_runs_on,
                "{kind:?}"
            );

            UnitCourse::Rests.publish(&unit);
            assert_eq!(course.latest(), UnitCourse::RunsOn, "{kind:?}");
            assert_eq!(course.read(), UnitCourse::Rests, "{kind:?}");
            assert!(course.awaits_change(), "{kind:?}");
        }
    }

    /// A branch that acts can read a change before it waits for one. The change wakes it all the
    /// same, once, and a course that is published again wakes nobody.
    #[nervix_primitives::test]
    async fn a_change_that_was_read_still_wakes_the_branch_once() {
        let (unit, course) = watch::channel(UnitCourse::RunsOn);
        let mut course = BranchCourse::follow(course, ModelKind::Reorderer);

        UnitCourse::Ends.publish(&unit);
        assert_eq!(course.read(), UnitCourse::Ends);
        assert_eq!(
            course
                .changed()
                .now_or_never()
                .assured("the change was read and not taken"),
            Some(UnitCourse::Ends)
        );

        UnitCourse::Ends.publish(&unit);
        assert!(course.changed().now_or_never().is_none());
    }

    /// A unit whose handle is gone publishes nothing any more, so its branch keeps the last course
    /// and stops waiting instead of waking again and again.
    #[nervix_primitives::test]
    async fn a_branch_without_a_publisher_stops_waiting() {
        let (unit, course) = watch::channel(UnitCourse::Ends);
        let mut course = BranchCourse::follow(course, ModelKind::Reorderer);
        assert!(course.awaits_change());

        drop(unit);

        assert_eq!(course.changed().await, None);
        assert!(!course.awaits_change());
        assert_eq!(course.latest(), UnitCourse::Ends);
    }
}
