//! Proofs of the decision about one key that a change of state meets while the key moves between
//! the units of its graph node.
//!
//! Layer: test harness.
//!
//! - **Owns.** The claims of the decision over every way up to three units can have ended their
//!   visits of the key, with full-width unit numbers and starts: a state is changed exactly when no
//!   visit changed it before, no key is passed over that nobody changed, and a key is asked for
//!   only while another unit gave it away.
//! - **Depends on.** The production decision.
//! - **Must not know.** What state a key has, how a visit ends, or where the decision is applied.

use nervix_models::{BranchKeyFingerprint, CheckpointLineage, HolderStart, KeyVisit, Unit};

use super::{ClaimOrigin, HolderCopy, KeyHold, KeyStep, KeyVisits, StateOrigin, VisitedInHolder};

/// The most visits of one key a proof considers.
const VISITS: usize = 3;

/// A unit that can hold a key: the one execution of a graph node, or any partition of it. An
/// instance of an ingestor or emitter holds no key.
fn holding_unit() -> Unit {
    if kani::any() {
        Unit::SINGLE
    } else {
        Unit::partition(kani::any())
    }
}

/// One start of a unit, by the two numbers that order it.
#[derive(Clone, Copy, PartialEq)]
struct StartCase {
    lineage: u64,
    sequence: u64,
}

impl StartCase {
    fn symbolic() -> Self {
        Self {
            lineage: kani::any(),
            sequence: kani::any(),
        }
    }

    fn start(self) -> HolderStart {
        HolderStart {
            lineage: CheckpointLineage::new(self.lineage),
            sequence: self.sequence,
        }
    }

    /// Whether this start came no later than `other`: the history the owner runs in decides, then
    /// the count of its process.
    fn no_later_than(self, other: Self) -> bool {
        if self.lineage == other.lineage {
            self.sequence <= other.sequence
        } else {
            self.lineage < other.lineage
        }
    }
}

/// One visit of the key in a unit that held it outside its partition, or had held it.
#[derive(Clone, Copy)]
struct VisitCase {
    holder: Unit,
    start: StartCase,
    settled: bool,
}

impl VisitCase {
    fn symbolic() -> Self {
        Self {
            holder: holding_unit(),
            start: StartCase::symbolic(),
            settled: kani::any(),
        }
    }

    fn visited(self) -> VisitedInHolder {
        VisitedInHolder {
            fingerprint: BranchKeyFingerprint::new([0; 32]),
            at: ClaimOrigin {
                holder: self.holder,
                start: self.start.start(),
            },
            visit: if self.settled {
                KeyVisit::Settled
            } else {
                KeyVisit::Left
            },
        }
    }
}

/// What the visits of one key come to for the unit `home`, which its partition count places the
/// key in, read visit by visit.
#[derive(Default)]
struct Tally {
    /// A visit settled the key, in any unit.
    settled: bool,
    /// A visit settled it in `home` itself.
    settled_at_home: bool,
    /// A visit of another unit found no state of the key left.
    gone_elsewhere: bool,
    /// A visit was one of `home`, however it ended.
    at_home: bool,
}

/// Every way up to three units can have visited one key.
struct KeyCase {
    home: Unit,
    visits: [VisitCase; VISITS],
    count: usize,
    may_demand: bool,
}

impl KeyCase {
    fn symbolic() -> Self {
        Self {
            home: holding_unit(),
            visits: [
                VisitCase::symbolic(),
                VisitCase::symbolic(),
                VisitCase::symbolic(),
            ],
            count: kani::any_where(|count: &usize| *count <= VISITS),
            may_demand: kani::any(),
        }
    }

    /// Reads the production answer for the visits of this case. Each number of visits is a path
    /// of its own, so the verifier follows a slice of a known length.
    fn read<T>(&self, answer: impl Fn(KeyVisits<'_>) -> T) -> T {
        let [first, second, third] = self.visits;
        let visits = [first.visited(), second.visited(), third.visited()];
        match self.count {
            0 => answer(KeyVisits::new(&[])),
            1 => answer(KeyVisits::new(&visits[..1])),
            2 => answer(KeyVisits::new(&visits[..2])),
            _ => answer(KeyVisits::new(&visits)),
        }
    }

    fn step_held(&self, state: u8, origin: StateOrigin, copy: HolderCopy) -> KeyStep<u8> {
        self.read(|visits| {
            let hold = KeyHold::Held {
                state,
                origin,
                copy,
            };
            visits.step(self.home, hold, self.may_demand)
        })
    }

    fn tally(&self) -> Tally {
        let mut tally = Tally::default();
        for index in 0..VISITS {
            if index < self.count {
                let visit = self.visits[index];
                let here = visit.holder == self.home;
                tally.at_home |= here;
                tally.settled |= visit.settled;
                tally.settled_at_home |= visit.settled && here;
                tally.gone_elsewhere |= !visit.settled && !here;
            }
        }
        tally
    }

    /// Whether a visit changed the state that `holder` gave away under `released`: it settled the
    /// key in that unit no later than the release.
    fn changed_before(&self, holder: Unit, released: StartCase) -> bool {
        let mut changed = false;
        for index in 0..VISITS {
            let visit = self.visits[index];
            changed |= index < self.count
                && visit.settled
                && visit.holder == holder
                && visit.start.no_later_than(released);
        }
        changed
    }
}

fn holder_copy() -> HolderCopy {
    if kani::any() {
        HolderCopy::Readable
    } else {
        HolderCopy::Unread
    }
}

/// A state whose origin the unit knows is left alone exactly when a visit changed it before its
/// holder gave it away. Otherwise the unit changes this very state, once nobody can read the copy
/// the holder kept.
#[kani::proof]
#[kani::unwind(5)]
fn a_claimed_state_is_changed_exactly_when_no_visit_changed_it_before() {
    let case = KeyCase::symbolic();
    let holder = holding_unit();
    let released = StartCase::symbolic();
    let state: u8 = kani::any();
    let copy = holder_copy();
    let origin = ClaimOrigin {
        holder,
        start: released.start(),
    };
    let step = case.step_held(state, StateOrigin::Claimed(origin), copy);

    let changed = case.changed_before(holder, released);
    if changed {
        assert!(step == KeyStep::LeaveAlone, "a change reaches a state once");
    } else if copy == HolderCopy::Readable {
        assert!(
            step == KeyStep::Wait,
            "a state goes only once its readers cannot fall back to the copy"
        );
    } else {
        assert!(
            step == KeyStep::Change(state),
            "a state no visit changed is changed here"
        );
    }

    let first = case.visits[0];
    let only_first = case.count == 1 && first.settled;
    kani::cover!(
        only_first && first.holder == holder && first.start == released,
        "the start that settled the key gave it away"
    );
    kani::cover!(
        only_first
            && first.holder == holder
            && first.start.lineage == released.lineage
            && released.sequence.checked_add(1) == Some(first.start.sequence),
        "the next start settled a copy that was left behind"
    );
    kani::cover!(
        only_first
            && first.holder == holder
            && first.start.lineage < released.lineage
            && first.start.sequence > released.sequence,
        "an earlier owner run settled the key under a greater number"
    );
    kani::cover!(
        only_first && first.holder != holder && first.start == released,
        "another unit settled the key under the same start"
    );
    kani::cover!(
        changed && case.count == VISITS && !case.visits[0].settled && !case.visits[1].settled,
        "only the last of three visits settled the key"
    );
    kani::cover!(
        changed && released.lineage == u64::MAX && released.sequence == u64::MAX,
        "the last start of all gave the key away"
    );
}

/// A state whose origin the unit does not know is never changed again by the unit that settled it,
/// never passed over when nobody settled it, and never removed while another unit's copy of it can
/// be read and the unit can still ask for that copy.
#[kani::proof]
#[kani::unwind(5)]
fn a_state_of_unknown_origin_is_changed_once_and_never_passed_over() {
    let case = KeyCase::symbolic();
    let state: u8 = kani::any();
    let copy = holder_copy();
    let step = case.step_held(state, StateOrigin::Unknown, copy);

    let tally = case.tally();
    match step {
        KeyStep::Change(changed) => {
            assert!(changed == state, "the unit changes the state it has");
            assert!(!tally.settled_at_home, "the unit settled this state");
            assert!(
                !tally.settled || tally.gone_elsewhere,
                "every unit that was visited settled the key"
            );
            assert!(
                !tally.gone_elsewhere || copy == HolderCopy::Unread || !case.may_demand,
                "a copy that can be read may stay behind"
            );
        }
        KeyStep::LeaveAlone => {
            assert!(tally.settled, "nobody settled the key");
            assert!(
                tally.settled_at_home || !tally.gone_elsewhere,
                "the state may come from a unit that did not settle it"
            );
        }
        KeyStep::Demand => {
            assert!(case.may_demand, "a unit asks for a key once");
            assert!(tally.gone_elsewhere, "no other unit gave the key away");
            assert!(!tally.settled_at_home, "the unit settled this state");
            assert!(copy == HolderCopy::Readable, "no copy can be read");
        }
        KeyStep::Absent | KeyStep::Wait => panic!("the unit has a state it can decide about"),
    }

    kani::cover!(case.count == 0, "no other unit held the key");
    kani::cover!(
        case.count == 1 && tally.settled_at_home,
        "the unit held the key for a unit yet to be found"
    );
    kani::cover!(
        case.count == VISITS && !tally.at_home && !tally.gone_elsewhere,
        "three other units settled the key"
    );
    kani::cover!(
        tally.settled && tally.gone_elsewhere && matches!(step, KeyStep::Change(_)),
        "one unit settled the key and another had given it away"
    );
    kani::cover!(
        matches!(step, KeyStep::Demand),
        "a copy that can be read is asked for"
    );
}

/// A state of the unit's own is changed exactly when the unit did not change it itself, whatever
/// other units did with theirs. The unit neither waits for another copy nor asks for one.
#[kani::proof]
#[kani::unwind(5)]
fn a_state_of_the_units_own_is_changed_unless_the_unit_changed_it() {
    let case = KeyCase::symbolic();
    let state: u8 = kani::any();
    let copy = holder_copy();
    let step = case.step_held(state, StateOrigin::Own, copy);

    let tally = case.tally();
    if tally.settled_at_home {
        assert!(
            step == KeyStep::LeaveAlone,
            "the unit changed this state before"
        );
    } else {
        assert!(
            step == KeyStep::Change(state),
            "nobody but the unit changes this state"
        );
    }

    kani::cover!(case.count == 0, "no other unit held the key");
    kani::cover!(
        case.count == VISITS && !tally.at_home && !tally.gone_elsewhere,
        "three other units settled states of their own"
    );
    kani::cover!(
        case.count == VISITS && tally.settled_at_home && !case.visits[2].settled,
        "the unit settled its state and another had given one away"
    );
    kani::cover!(
        tally.at_home && !tally.settled_at_home && tally.settled,
        "the unit gave the key away, and it came back beside another unit's state"
    );
    kani::cover!(
        copy == HolderCopy::Readable && case.may_demand && tally.gone_elsewhere,
        "a copy that can be read and asked for is left alone"
    );
}

/// A key the unit has no state of is asked for exactly while it can be and another unit gave it
/// away. It counts as absent only when no visit counted its branch and the unit gave nothing away.
/// A key on its way is waited for, and one the unit gave away is left to its new unit.
#[kani::proof]
#[kani::unwind(5)]
fn a_key_without_state_is_asked_for_or_counted_once() {
    let case = KeyCase::symbolic();
    let tally = case.tally();
    let step = case.read(|visits| visits.step(case.home, KeyHold::<u8>::NotHeld, case.may_demand));

    let asked = case.may_demand && tally.gone_elsewhere;
    assert!((step == KeyStep::Demand) == asked);
    if !asked {
        let counted_or_given = tally.settled || tally.at_home;
        assert!((step == KeyStep::LeaveAlone) == counted_or_given);
        assert!((step == KeyStep::Absent) != counted_or_given);
    }
    let moving = case.read(|visits| visits.step(case.home, KeyHold::<u8>::Moving, case.may_demand));
    assert!(moving == KeyStep::Wait);
    let given_away =
        case.read(|visits| visits.step(case.home, KeyHold::<u8>::GivenAway, case.may_demand));
    assert!(given_away == KeyStep::LeaveAlone);
    assert!(case.read(|visits| visits.settled()) == tally.settled);

    kani::cover!(case.count == 0, "no unit held the key");
    kani::cover!(
        !case.may_demand && case.count == VISITS && !tally.at_home && !tally.settled,
        "three units gave the key away and it was asked for already"
    );
    kani::cover!(
        case.count == 1 && tally.at_home && !tally.settled,
        "the unit itself gave the key away"
    );
    kani::cover!(
        asked && tally.settled,
        "one unit settled the key and another had given it away"
    );
    kani::cover!(
        case.count == 1
            && case.visits[0].holder == Unit::partition(u32::MAX)
            && case.home == Unit::SINGLE,
        "the last partition number held the key of a node that runs once"
    );
}
