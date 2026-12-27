//! What becomes of a processor unit and of the state it keeps, as the unit's branches need to know.
//!
//! Layer: data plane.
//! - **Owns.** The courses a unit can be on, the publication that takes a course from the unit's
//!   handle to its branches, the way back from a course of a change that failed, which changes of
//!   it a branch waits for, and whether a branch can owe a result it left in its state.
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

use meticulous::OptionExt as _;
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
    /// Nothing goes on from the unit's state: the domain's next graph has no such unit, or a change
    /// keeps its state under another identity. For a reorderer it ends the key its rows were admitted
    /// under: each branch releases the rows it holds, in the order of that key, as soon as it sees the
    /// end or, at the latest, as it stops, and every row that reaches it afterwards with its own batch.
    Ends,
    /// The statement that drops the processor destroys the unit with all it holds, so nothing waits
    /// any more for what one of its branches still sends.
    Dropped,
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

    /// Whether a result that falls due in the unit can stay in its state on this course, for whoever
    /// goes on from that state.
    fn leaves_results(self) -> bool {
        match self {
            Self::Rests | Self::Replaced | Self::HandedOver => true,
            Self::RunsOn | Self::Ends | Self::Dropped => false,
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

    /// Waits until the unit is dropped, which never happens once its handle is gone without a drop.
    pub(in crate::runtime) async fn until_dropped(unit: &mut watch::Receiver<Self>) {
        let dropped = unit
            .wait_for(|course| *course == Self::Dropped)
            .await
            .is_ok();
        if !dropped {
            std::future::pending::<()>().await;
        }
    }
}

/// A course that a change told a unit before it ended the unit.
///
/// Dropped, it puts the unit back on the course it was on. That reaches a unit that still runs only
/// where the change failed, because the change keeps this until it has ended the unit. A unit that
/// has been put on another course since stays on that one: whoever did so knew better what becomes
/// of it.
pub(in crate::runtime) struct ProvisionalCourse {
    unit: watch::Sender<UnitCourse>,
    before: UnitCourse,
    told: UnitCourse,
}

impl ProvisionalCourse {
    /// Puts the unit whose handle holds `unit` on `course`.
    pub(in crate::runtime) fn tell(unit: &watch::Sender<UnitCourse>, course: UnitCourse) -> Self {
        let mut before = course;
        unit.send_if_modified(|current| {
            before = *current;
            *current = course;
            before != course
        });
        Self {
            unit: unit.clone(),
            before,
            told: course,
        }
    }
}

impl Drop for ProvisionalCourse {
    fn drop(&mut self) {
        self.unit.send_if_modified(|current| {
            if *current != self.told || self.before == self.told {
                return false;
            }
            *current = self.before;
            true
        });
    }
}

/// Whether a branch can owe a result: one that fell due and that it left in its state instead of
/// sending it, for whoever goes on from that state.
///
/// A branch that ends for good while it owes one sends it first, because nobody goes on from its
/// state any more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum OwedResults {
    /// The branch sent whatever fell due.
    Nothing,
    /// A result can be due in the branch's state.
    Possibly,
}

impl OwedResults {
    /// What a branch can owe that has only just started: its state can come from a branch that left
    /// a result in it.
    pub(in crate::runtime) const fn of_a_new_branch() -> Self {
        Self::Possibly
    }

    /// What the branch can owe from the moment it acts on `course`.
    pub(in crate::runtime) fn acting_on(self, course: UnitCourse) -> Self {
        if course.leaves_results() {
            Self::Possibly
        } else {
            self
        }
    }

    /// What the branch can owe while none of its timers is due on `course`. A `frozen` unit runs no
    /// timer, so what falls due in it stays as well.
    pub(in crate::runtime) fn without_a_due_timer(course: UnitCourse, frozen: bool) -> Self {
        if frozen || course.leaves_results() {
            Self::Possibly
        } else {
            Self::Nothing
        }
    }
}

/// Per-branch rest state for a timed processor (`WindowProcessor` or `WasmProcessor`) during a
/// partition transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum BranchMoveRest {
    /// The transition is active and this branch still belongs to its unit's partition.
    Active,
    /// The branch's own partition gave the key away or its release is in flight, so timed results
    /// stay in state (`UnitCourse::HandedOver`) for the new partition's unit.
    Resting,
    /// The partition transition retired; this branch runs normally and no longer watches rest
    /// updates or re-checks its partition table before timers.
    Retired,
}

/// The course of its unit, as one branch follows it.
///
/// A reorderer releases the rows it holds as soon as their key ends, so its branch waits for every
/// change. Any other branch reads the course as it acts, and waits for a change only while its unit
/// does not run on, when results it leaves can become its own again, or while a partition
/// transition can rest this individual branch after its partition gives it away.
pub(in crate::runtime) struct BranchCourse {
    unit: watch::Receiver<UnitCourse>,
    /// Optional per-branch rest signal published by the unit supervisor when this branch's
    /// partition gives it away during a partition transition. While resting on a running unit,
    /// the effective course is [`UnitCourse::HandedOver`] so timed results stay in state for the
    /// new partition's unit.
    branch_rests: Option<watch::Receiver<BranchMoveRest>>,
    /// Whether this branch is currently resting (either from `branch_rests` or set locally right
    /// before a due timer saw that its own partition no longer holds it).
    resting: bool,
    /// The effective course the branch read last.
    latest: UnitCourse,
    /// Whether the unit's handle can still publish a change. A context without a unit, as a test
    /// builds, has no publisher, and its course never changes.
    is_published: bool,
    waits_for_every_change: bool,
}

impl BranchCourse {
    fn effective(unit: UnitCourse, resting: bool) -> UnitCourse {
        if resting && unit == UnitCourse::RunsOn {
            UnitCourse::HandedOver
        } else {
            unit
        }
    }

    /// The course a branch of a unit of `kind` follows, whose handle publishes it to `unit`.
    #[cfg(test)]
    pub(in crate::runtime) fn follow(unit: watch::Receiver<UnitCourse>, kind: ModelKind) -> Self {
        Self::follow_with_rest(unit, kind, None)
    }

    /// The course a branch of a unit of `kind` follows, combining the unit course `unit` with an
    /// optional per-branch `branch_rests` signal during a partition transition.
    pub(in crate::runtime) fn follow_with_rest(
        mut unit: watch::Receiver<UnitCourse>,
        kind: ModelKind,
        mut branch_rests: Option<watch::Receiver<BranchMoveRest>>,
    ) -> Self {
        let unit_course = UnitCourse::observe(&mut unit);
        let resting = match branch_rests.as_mut() {
            Some(rest) => {
                let state = *rest.borrow_and_update();
                match state {
                    BranchMoveRest::Active => false,
                    BranchMoveRest::Resting => true,
                    BranchMoveRest::Retired => {
                        branch_rests = None;
                        false
                    }
                }
            }
            None => false,
        };
        let latest = Self::effective(unit_course, resting);
        Self {
            unit,
            branch_rests,
            resting,
            latest,
            is_published: true,
            waits_for_every_change: kind == ModelKind::Reorderer,
        }
    }

    /// Whether this branch still participates in an active partition transition rest watch.
    pub(in crate::runtime) fn has_move_rest(&self) -> bool {
        self.branch_rests.is_some()
    }

    /// Marks this branch as resting locally until its unit supervisor publishes an update (for
    /// example, right before a due timer when a fresh read of the own partition table shows the
    /// partition already gave the branch away).
    pub(in crate::runtime) fn rest_locally(&mut self) {
        self.resting = true;
        self.latest = Self::effective(UnitCourse::current(&self.unit), true);
    }

    /// The course the branch read last.
    pub(in crate::runtime) fn latest(&self) -> UnitCourse {
        self.latest
    }

    /// Reads the course the unit is on now, as the branch does when it acts. A change it finds still
    /// wakes a branch that waits for one.
    pub(in crate::runtime) fn read(&mut self) -> UnitCourse {
        let unit_course = UnitCourse::current(&self.unit);
        let resting = match self.branch_rests.as_ref() {
            Some(rest) => {
                let current = rest.borrow();
                match *current {
                    BranchMoveRest::Resting => true,
                    BranchMoveRest::Active => {
                        if current.has_changed() {
                            false
                        } else {
                            self.resting
                        }
                    }
                    BranchMoveRest::Retired => false,
                }
            }
            None => self.resting,
        };
        self.resting = resting;
        self.latest = Self::effective(unit_course, resting);
        self.latest
    }

    /// Whether the branch waits for the next change beside its other events.
    pub(in crate::runtime) fn awaits_change(&self) -> bool {
        (self.is_published && (self.waits_for_every_change || self.latest != UnitCourse::RunsOn))
            || self.branch_rests.is_some()
    }

    fn observe_move_rest(&mut self) {
        let state = match self.branch_rests.as_mut() {
            Some(rest) => *rest.borrow_and_update(),
            None => return,
        };
        match state {
            BranchMoveRest::Active => self.resting = false,
            BranchMoveRest::Resting => self.resting = true,
            BranchMoveRest::Retired => {
                self.resting = false;
                self.branch_rests = None;
            }
        }
    }

    /// Waits for the next change and reads it, or answers nothing once no change can come any more.
    pub(in crate::runtime) async fn changed(&mut self) -> Option<UnitCourse> {
        let unit_open = self.is_published;
        let rest_open = self.branch_rests.is_some();
        if !unit_open && !rest_open {
            return None;
        }
        nervix_primitives::select! {
            result = self.unit.changed(), if unit_open => {
                if result.is_err() {
                    self.is_published = false;
                    if self.branch_rests.is_none() {
                        return None;
                    }
                    return Some(self.latest);
                }
                let unit_course = UnitCourse::observe(&mut self.unit);
                self.observe_move_rest();
                self.latest = Self::effective(unit_course, self.resting);
                Some(self.latest)
            }
            result = async {
                self.branch_rests
                    .as_mut()
                    .assured("this select arm only runs while branch_rests is present")
                    .changed()
                    .await
            }, if rest_open => {
                if result.is_err() {
                    self.branch_rests = None;
                    if !self.is_published {
                        return None;
                    }
                    return Some(self.latest);
                }
                self.observe_move_rest();
                self.latest = Self::effective(UnitCourse::current(&self.unit), self.resting);
                Some(self.latest)
            }
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use futures_util::FutureExt as _;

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

    /// A change that failed takes back what it told a unit, and nothing that the unit was told
    /// since. Where a second part of the change told the unit the same, the first one takes it
    /// back.
    #[nervix_primitives::test]
    async fn a_change_that_failed_puts_its_unit_back_on_the_course_it_was_on() {
        let (unit, mut course) = watch::channel(UnitCourse::Rests);
        let told = ProvisionalCourse::tell(&unit, UnitCourse::HandedOver);
        assert_eq!(UnitCourse::observe(&mut course), UnitCourse::HandedOver);
        let told_again = ProvisionalCourse::tell(&unit, UnitCourse::HandedOver);
        drop(told_again);
        assert!(
            course.changed().now_or_never().is_none(),
            "the change that told the unit first goes on"
        );
        drop(told);
        assert_eq!(UnitCourse::observe(&mut course), UnitCourse::Rests);

        let told = ProvisionalCourse::tell(&unit, UnitCourse::Ends);
        UnitCourse::RunsOn.publish(&unit);
        drop(told);
        assert_eq!(UnitCourse::current(&course), UnitCourse::RunsOn);
    }

    /// A branch can owe a result from the moment its unit leaves one, and still once the unit runs
    /// on, until no timer of the branch is due any more. A new branch can owe one too.
    #[test]
    fn a_branch_can_owe_a_result_until_none_is_due_while_its_unit_sends_them() {
        assert_eq!(
            OwedResults::of_a_new_branch().acting_on(UnitCourse::RunsOn),
            OwedResults::Possibly,
            "a timer may still be due"
        );

        for (course, owed) in [
            (UnitCourse::RunsOn, OwedResults::Nothing),
            (UnitCourse::Ends, OwedResults::Nothing),
            (UnitCourse::Dropped, OwedResults::Nothing),
            (UnitCourse::Rests, OwedResults::Possibly),
            (UnitCourse::Replaced, OwedResults::Possibly),
            (UnitCourse::HandedOver, OwedResults::Possibly),
        ] {
            let settled = OwedResults::without_a_due_timer(course, false);
            assert_eq!(settled, owed, "{course:?}");
            assert_eq!(OwedResults::Nothing.acting_on(course), owed, "{course:?}");
            assert_eq!(
                OwedResults::without_a_due_timer(course, true),
                OwedResults::Possibly,
                "a frozen unit runs no timer on {course:?}"
            );
            // The unit runs on before the branch had time to send what it left.
            assert_eq!(settled.acting_on(UnitCourse::RunsOn), owed, "{course:?}");
        }
    }

    /// Whoever waits for the drop of a unit sleeps through every other course, finds a drop that came
    /// before the wait, and keeps waiting for a unit whose handle went without one.
    #[nervix_primitives::test]
    async fn only_a_drop_ends_the_wait_for_one() {
        let (unit, mut course) = watch::channel(UnitCourse::RunsOn);
        UnitCourse::Ends.publish(&unit);
        assert!(
            UnitCourse::until_dropped(&mut course)
                .now_or_never()
                .is_none()
        );

        UnitCourse::Dropped.publish(&unit);
        drop(unit);
        UnitCourse::until_dropped(&mut course)
            .now_or_never()
            .assured("the unit was dropped before its handle went");

        let (unit, mut course) = watch::channel(UnitCourse::Ends);
        drop(unit);
        assert!(
            UnitCourse::until_dropped(&mut course)
                .now_or_never()
                .is_none()
        );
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

    /// A branch with a per-branch rest signal maps `RunsOn` to `HandedOver` while resting, wakes
    /// immediately on rest and un-rest transitions, preserves non-`RunsOn` unit courses, and drops
    /// its transition watch once the transition retires.
    #[nervix_primitives::test]
    async fn a_resting_branch_behaves_as_handed_over_until_it_resumes() {
        let (unit_tx, unit_rx) = watch::channel(UnitCourse::RunsOn);
        let (rest_tx, rest_rx) = watch::channel(BranchMoveRest::Active);
        let mut course =
            BranchCourse::follow_with_rest(unit_rx, ModelKind::WindowProcessor, Some(rest_rx));
        assert_eq!(course.latest(), UnitCourse::RunsOn);
        assert!(course.has_move_rest());
        assert!(course.awaits_change());

        rest_tx.send_replace(BranchMoveRest::Resting);
        assert_eq!(
            course
                .changed()
                .now_or_never()
                .assured("resting wakes the branch immediately"),
            Some(UnitCourse::HandedOver)
        );
        assert_eq!(course.read(), UnitCourse::HandedOver);

        UnitCourse::Dropped.publish(&unit_tx);
        assert_eq!(
            course
                .changed()
                .now_or_never()
                .assured("unit drop still overrides resting"),
            Some(UnitCourse::Dropped)
        );

        UnitCourse::RunsOn.publish(&unit_tx);
        assert_eq!(course.read(), UnitCourse::HandedOver);

        rest_tx.send_replace(BranchMoveRest::Active);
        assert_eq!(
            course
                .changed()
                .now_or_never()
                .assured("un-resting wakes the branch immediately"),
            Some(UnitCourse::RunsOn)
        );

        course.rest_locally();
        assert_eq!(course.read(), UnitCourse::HandedOver);

        rest_tx.send_replace(BranchMoveRest::Retired);
        assert_eq!(
            course
                .changed()
                .now_or_never()
                .assured("transition retirement wakes the branch and ends its rest"),
            Some(UnitCourse::RunsOn)
        );
        assert!(!course.has_move_rest());
        assert!(!course.awaits_change());
    }
}
