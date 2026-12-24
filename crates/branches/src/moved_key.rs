//! The rule by which a change of the state under a branch key reaches that state once, while the
//! key moves between the units of its graph node.
//!
//! Layer: data plane.
//! - **Owns.** What the unit a partition count places a key in does with the key for such a change:
//!   change the state it has, leave the key to where it was changed, ask for the state another unit
//!   gave away, or wait until the key can be decided.
//! - **Depends on.** Unit identities, the order of a unit's starts, and how the units that held the
//!   key outside its partition ended their visits.
//! - **Must not know.** What the state is or what the change does to it, how a unit claims or
//!   releases a key, how the keys of a change are found, or who asked for it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_models::{BranchKeyFingerprint, HolderStart, KeyVisit, Unit};

/// Where a unit took a key's state over from. The state holds everything the named start of the
/// holding unit, and the starts before it, did to the key, and nothing a later start did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct ClaimOrigin {
    pub holder: Unit,
    /// The start of the holding unit's part in the transition that released the key.
    pub start: HolderStart,
}

/// What one unit that held a key outside its partition did with it. Visits sort by the key's
/// fingerprint first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct VisitedInHolder {
    pub fingerprint: BranchKeyFingerprint,
    /// The unit, and the start of its part in the transition under which it visited the key.
    pub at: ClaimOrigin,
    pub visit: KeyVisit,
}

/// How a unit has one key.
pub enum KeyHold<S> {
    /// The unit is finding, claiming, building or releasing the key's state, which ends by itself.
    Moving,
    /// The unit keeps this state for the key.
    Held {
        state: S,
        origin: StateOrigin,
        copy: HolderCopy,
    },
    /// The unit gave the key's state to the unit the current partition count places the key in.
    GivenAway,
    /// The unit keeps no state for the key.
    NotHeld,
}

impl<S> KeyHold<S> {
    /// Whether the unit has a state of its own for the key, whatever other units have for it.
    pub fn is_own(&self) -> bool {
        matches!(
            self,
            Self::Held {
                origin: StateOrigin::Own,
                ..
            }
        )
    }
}

/// Where the state a unit keeps for a key came from, as far as the unit's present task knows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateOrigin {
    /// The task took the state over from there.
    Claimed(ClaimOrigin),
    /// The state is the unit's own, whatever other units have for the key: a record of the key
    /// reached the task when no other unit had a state to give away. Only a key that inherits its
    /// partition from an external one can have such a state in more than one unit, since its older
    /// and its newer records may be read from two external partitions at a time.
    Own,
    /// The state began in the unit, or an earlier task of the unit took it over.
    Unknown,
}

/// Whether the copy of a key's state that stays with the unit it was claimed from, until that unit
/// is told to forget it, can still be read as the key's state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HolderCopy {
    /// Nobody reads the copy, or none is left.
    Unread,
    /// A reader that finds no state in the key's own unit takes the copy instead.
    Readable,
}

/// What a unit does next with one key.
#[derive(Debug, PartialEq, Eq)]
pub enum KeyStep<S> {
    /// Change this state.
    Change(S),
    /// The key's state was changed in the unit it came from, or another unit has it.
    LeaveAlone,
    /// The key has no state left to change.
    Absent,
    /// Ask for the state another unit gave away, and then look at the key again.
    Demand,
    /// Look at the key again once the unit went on.
    Wait,
}

/// What is known of one key to the unit the current partition count places it in: how the units
/// that held the key outside its partition ended their visits.
#[derive(Clone, Copy)]
pub struct KeyVisits<'a> {
    visits: &'a [VisitedInHolder],
}

impl<'a> KeyVisits<'a> {
    /// The visits of one key in every unit that held it outside its partition.
    pub const fn new(visits: &'a [VisitedInHolder]) -> Self {
        Self { visits }
    }

    /// Whether one of the units settled the key, and so counted its branch.
    pub fn settled(self) -> bool {
        self.visits
            .iter()
            .any(|visit| visit.visit == KeyVisit::Settled)
    }

    /// What `unit`, which the current partition count places the key in, does with the key it has
    /// as `hold` says. `may_demand` says whether the unit can ask for the key's state and has not
    /// done so for this change.
    ///
    /// Each state of the key is changed once: where it lay when the holding units were visited, or
    /// here when it had left them by then.
    pub fn step<S>(self, unit: Unit, hold: KeyHold<S>, may_demand: bool) -> KeyStep<S> {
        let (state, origin, copy) = match hold {
            KeyHold::Moving => return KeyStep::Wait,
            KeyHold::GivenAway => return KeyStep::LeaveAlone,
            KeyHold::NotHeld => return self.step_without_state(unit, may_demand),
            KeyHold::Held {
                state,
                origin,
                copy,
            } => (state, origin, copy),
        };
        match origin {
            StateOrigin::Claimed(claimed) => {
                if self.settled_before(claimed) {
                    return KeyStep::LeaveAlone;
                }
                match copy {
                    HolderCopy::Unread => KeyStep::Change(state),
                    // A change that removes the state here would bring the copy back to its
                    // readers.
                    HolderCopy::Readable => KeyStep::Wait,
                }
            }
            // What another unit did was done to that unit's own state of the key.
            StateOrigin::Own if self.settled_in(unit) => KeyStep::LeaveAlone,
            StateOrigin::Own => KeyStep::Change(state),
            StateOrigin::Unknown => {
                if self.settled_in(unit) {
                    return KeyStep::LeaveAlone;
                }
                if self.left_outside(unit) {
                    // The unit took the state over before its present task began, so the copy it
                    // came from may be there still. Claiming the key again has that copy
                    // forgotten.
                    return match copy {
                        HolderCopy::Readable if may_demand => KeyStep::Demand,
                        HolderCopy::Readable | HolderCopy::Unread => KeyStep::Change(state),
                    };
                }
                // Whatever a visited unit still held then, it can only have given away changed.
                if self.settled() {
                    KeyStep::LeaveAlone
                } else {
                    KeyStep::Change(state)
                }
            }
        }
    }

    fn step_without_state<S>(self, unit: Unit, may_demand: bool) -> KeyStep<S> {
        if may_demand && self.left_outside(unit) {
            return KeyStep::Demand;
        }
        let left_here = self.visits.iter().any(|visit| visit.at.holder == unit);
        if left_here || self.settled() {
            KeyStep::LeaveAlone
        } else {
            KeyStep::Absent
        }
    }

    /// Whether `origin` had settled the key when it gave the key's state away. What one start of a
    /// unit did to a key, its later starts hold too, and a start settles no key it released.
    fn settled_before(self, origin: ClaimOrigin) -> bool {
        self.visits.iter().any(|visit| {
            visit.visit == KeyVisit::Settled
                && visit.at.holder == origin.holder
                && visit.at.start <= origin.start
        })
    }

    /// Whether `unit` itself settled the key while it held it for a unit yet to be found.
    fn settled_in(self, unit: Unit) -> bool {
        self.visits
            .iter()
            .any(|visit| visit.visit == KeyVisit::Settled && visit.at.holder == unit)
    }

    /// Whether another unit than `unit` had no state of the key left when it was visited.
    fn left_outside(self, unit: Unit) -> bool {
        self.visits
            .iter()
            .any(|visit| visit.visit == KeyVisit::Left && visit.at.holder != unit)
    }
}

#[cfg(kani)]
mod kani_proofs;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
