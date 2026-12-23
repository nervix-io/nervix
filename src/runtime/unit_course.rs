//! What becomes of a processor unit and of the state it keeps, as the unit's branches need to know.
//!
//! Layer: data plane.
//! - **Owns.** The courses a unit can be on, and the publication that takes a course from the unit's
//!   handle to its branches.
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
