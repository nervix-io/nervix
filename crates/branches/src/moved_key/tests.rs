//! Examples of the decision about one key in every way the key can have moved between units.
//!
//! Layer: test harness.
//! - **Owns.** Examples of each step of the decision: a key nobody held elsewhere, one its holder
//!   changed, one that left its holder and arrived or did not, one whose copy stays readable, one
//!   its own unit held before, and one that several units have a state of their own for.
//! - **Depends on.** The production decision.
//! - **Must not know.** What state a key has or how a unit claims it.

use nervix_models::{BranchKeyFingerprint, CheckpointLineage, HolderStart, KeyVisit, Unit};

use super::{ClaimOrigin, HolderCopy, KeyHold, KeyStep, KeyVisits, StateOrigin, VisitedInHolder};

/// The unit the current partition count places the key in.
const HOME: Unit = Unit::partition(5);
/// The unit the previous partition count placed the key in.
const HOLDER: Unit = Unit::partition(1);
/// The state the unit has for the key, which a decision hands back.
const STATE: &str = "the key's state";

/// The start of `holder` numbered `sequence`, all under one owner run.
fn at(holder: Unit, sequence: u64) -> ClaimOrigin {
    ClaimOrigin {
        holder,
        start: start(1, sequence),
    }
}

fn start(lineage: u64, sequence: u64) -> HolderStart {
    HolderStart {
        lineage: CheckpointLineage::new(lineage),
        sequence,
    }
}

fn settled(at: ClaimOrigin) -> VisitedInHolder {
    visit(at, KeyVisit::Settled)
}

fn left(at: ClaimOrigin) -> VisitedInHolder {
    visit(at, KeyVisit::Left)
}

fn visit(at: ClaimOrigin, visit: KeyVisit) -> VisitedInHolder {
    VisitedInHolder {
        fingerprint: BranchKeyFingerprint::new([7; 32]),
        at,
        visit,
    }
}

fn held(claimed: Option<ClaimOrigin>, copy: HolderCopy) -> KeyHold<&'static str> {
    let origin = match claimed {
        Some(claimed) => StateOrigin::Claimed(claimed),
        None => StateOrigin::Unknown,
    };
    held_from(origin, copy)
}

fn held_from(origin: StateOrigin, copy: HolderCopy) -> KeyHold<&'static str> {
    KeyHold::Held {
        state: STATE,
        origin,
        copy,
    }
}

/// What the key's own unit does with it once `visits` are known.
fn decide(
    visits: &[VisitedInHolder],
    hold: KeyHold<&'static str>,
    may_demand: bool,
) -> KeyStep<&'static str> {
    KeyVisits::new(visits).step(HOME, hold, may_demand)
}

#[test]
fn a_key_no_holding_unit_had_is_changed_where_it_lies() {
    for copy in [HolderCopy::Unread, HolderCopy::Readable] {
        assert_eq!(decide(&[], held(None, copy), true), KeyStep::Change(STATE));
    }
    assert_eq!(decide(&[], KeyHold::NotHeld, true), KeyStep::Absent);
    assert!(!KeyVisits::new(&[]).settled());
}

#[test]
fn a_key_its_holder_changed_is_left_alone_wherever_it_went_since() {
    let visits = [settled(at(HOLDER, 2))];
    assert!(KeyVisits::new(&visits).settled());
    for hold in [
        // Not claimed yet.
        KeyHold::NotHeld,
        // Claimed from the start that changed it.
        held(Some(at(HOLDER, 2)), HolderCopy::Readable),
        held(Some(at(HOLDER, 2)), HolderCopy::Unread),
        // The holder moved to another node before it gave the changed state away.
        held(Some(at(HOLDER, 3)), HolderCopy::Unread),
        // Claimed by an earlier task of the unit.
        held(None, HolderCopy::Unread),
        held(None, HolderCopy::Readable),
    ] {
        assert_eq!(decide(&visits, hold, true), KeyStep::LeaveAlone);
    }
}

/// The holder ended before it heard that its copy can go, and ran that copy again as if nobody had
/// claimed it.
#[test]
fn a_change_of_a_copy_that_was_left_behind_does_not_stand_for_the_key() {
    let visits = [settled(at(HOLDER, 4))];
    let claimed = Some(at(HOLDER, 3));
    assert_eq!(
        decide(&visits, held(claimed, HolderCopy::Unread), true),
        KeyStep::Change(STATE)
    );
    assert_eq!(
        decide(&visits, held(claimed, HolderCopy::Readable), true),
        KeyStep::Wait,
        "the state goes only once its readers cannot fall back to the copy"
    );
}

#[test]
fn a_key_that_left_its_holder_is_changed_here_once_no_copy_can_be_read() {
    let visits = [left(at(HOLDER, 2))];
    let claimed = Some(at(HOLDER, 2));
    assert!(!KeyVisits::new(&visits).settled());
    assert_eq!(decide(&visits, KeyHold::Moving, true), KeyStep::Wait);
    assert_eq!(
        decide(&visits, held(claimed, HolderCopy::Readable), true),
        KeyStep::Wait
    );
    assert_eq!(
        decide(&visits, held(claimed, HolderCopy::Unread), true),
        KeyStep::Change(STATE)
    );
}

#[test]
fn a_key_that_left_its_holder_and_did_not_arrive_is_asked_for_once() {
    let visits = [left(at(HOLDER, 2))];
    assert_eq!(decide(&visits, KeyHold::NotHeld, true), KeyStep::Demand);
    assert_eq!(
        decide(&visits, KeyHold::NotHeld, false),
        KeyStep::Absent,
        "no unit has the key once the unit asked for it and still has nothing"
    );
}

/// The unit's present task does not know where the state came from, so the copy may be there still.
#[test]
fn a_key_an_earlier_task_claimed_is_asked_for_again_only_while_a_copy_can_be_read() {
    let visits = [left(at(HOLDER, 2))];
    assert_eq!(
        decide(&visits, held(None, HolderCopy::Readable), true),
        KeyStep::Demand
    );
    for (copy, may_demand) in [
        (HolderCopy::Readable, false),
        (HolderCopy::Unread, true),
        (HolderCopy::Unread, false),
    ] {
        assert_eq!(
            decide(&visits, held(None, copy), may_demand),
            KeyStep::Change(STATE)
        );
    }
}

/// Where a key of an inherited partition belongs is unknown until a record of it arrives, so the
/// unit that turns out to be its own was visited as a holding unit before.
#[test]
fn a_key_its_own_unit_changed_before_it_was_known_to_be_there_is_changed_once() {
    let visits = [settled(at(HOME, 1))];
    for hold in [
        held(None, HolderCopy::Unread),
        held(None, HolderCopy::Readable),
        KeyHold::NotHeld,
        KeyHold::GivenAway,
    ] {
        assert_eq!(decide(&visits, hold, true), KeyStep::LeaveAlone);
    }
}

#[test]
fn a_key_the_unit_gave_away_is_left_to_the_unit_that_claimed_it() {
    let visits = [left(at(HOME, 1))];
    assert_eq!(
        decide(&visits, KeyHold::GivenAway, true),
        KeyStep::LeaveAlone
    );
    assert_eq!(decide(&visits, KeyHold::NotHeld, true), KeyStep::LeaveAlone);
}

/// A unit under inherited partitions gives a key up until a record tells which unit owns it, and
/// takes the state up again where it lies when that is the unit itself.
#[test]
fn a_key_that_came_back_to_the_unit_that_gave_it_up_is_changed_there() {
    let visits = [left(at(HOME, 1))];
    for copy in [HolderCopy::Unread, HolderCopy::Readable] {
        assert_eq!(
            decide(&visits, held(None, copy), true),
            KeyStep::Change(STATE)
        );
    }
}

#[test]
fn a_state_claimed_from_one_unit_is_not_taken_for_what_another_unit_changed() {
    let visits = [left(at(HOLDER, 2)), settled(at(Unit::partition(2), 1))];
    assert_eq!(
        decide(&visits, held(Some(at(HOLDER, 2)), HolderCopy::Unread), true),
        KeyStep::Change(STATE)
    );
}

/// Older records of a key keep one unit busy with it while newer ones begin it in another. When one
/// of the two starts anew it counts the key as one it may hold for others, and is visited for it.
#[test]
fn a_state_of_the_units_own_is_changed_whatever_another_unit_did_with_its_own() {
    for visits in [
        vec![],
        vec![settled(at(HOLDER, 2))],
        vec![left(at(HOLDER, 2))],
        // Another unit took the state this one had given away before, and it is back since.
        vec![settled(at(HOLDER, 2)), left(at(HOME, 1))],
    ] {
        for copy in [HolderCopy::Unread, HolderCopy::Readable] {
            for may_demand in [true, false] {
                assert_eq!(
                    decide(&visits, held_from(StateOrigin::Own, copy), may_demand),
                    KeyStep::Change(STATE),
                    "{visits:?}"
                );
            }
        }
    }

    let visits = [settled(at(HOLDER, 2)), settled(at(HOME, 1))];
    assert_eq!(
        decide(
            &visits,
            held_from(StateOrigin::Own, HolderCopy::Unread),
            true
        ),
        KeyStep::LeaveAlone,
        "the unit changed the state itself before a record told that the key belongs there"
    );
}

#[test]
fn a_later_owner_of_the_holding_unit_is_a_later_start_whatever_its_sequence() {
    let origin = |start| ClaimOrigin {
        holder: HOLDER,
        start,
    };
    let earlier = origin(start(1, 9));
    let later = origin(start(2, 0));
    assert_eq!(
        decide(
            &[settled(earlier)],
            held(Some(later), HolderCopy::Unread),
            true
        ),
        KeyStep::LeaveAlone
    );
    assert_eq!(
        decide(
            &[settled(later)],
            held(Some(earlier), HolderCopy::Unread),
            true
        ),
        KeyStep::Change(STATE)
    );
}
