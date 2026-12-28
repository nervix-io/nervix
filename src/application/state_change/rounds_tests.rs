//! Layer: test harness.
//!
//! - **Owns.** The steps a statement takes through the units of a graph node, while its keys stay
//!   where they are and while they move, compared with a model of the units.
//! - **Depends on.** The planner of the steps alone.
//! - **Must not know.** How a unit is reached or how it changes a branch.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeSet, num::NonZeroU16};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::Entropy;
use nervix_interconnect::state_change::{ConfirmedPartitions, UnitTaskId, VISITED_BYTES_MAX};
use nervix_models::{
    BranchKeyFingerprint, BranchKeyPosition, CheckpointLineage, HolderStart, KeyVisit,
};
use nonzero_ext::nonzero;

use super::*;

/// The position of the key with this number. Keys sort by their numbers.
fn pos(number: u8) -> BranchKeyPosition {
    BranchKeyPosition::new(vec![number])
}

/// The fingerprint of the key with this number: under `n` partitions the key `k` lies in partition
/// `k mod n`, while its fingerprint reverses the byte order from its key-order position so tests
/// never confuse the two orders.
fn fingerprint(number: u8) -> BranchKeyFingerprint {
    let mut digest = [0; 32];
    digest[0] = number;
    digest[1] = u8::MAX - number;
    BranchKeyFingerprint::new(digest)
}

/// The units of a graph node with this many partitions, one of which runs as the single unit.
fn units(count: u16) -> Vec<Unit> {
    match NonZeroU16::new(count) {
        Some(count) => ResolvedParametrizerPartitions::Direct(count).units(),
        None => Vec::new(),
    }
}

/// Units of `current` partitions that take keys over from units of `previous` partitions.
fn moving(previous: u16, current: NonZeroU16) -> TargetUnits {
    TargetUnits {
        homes: units(current.get()),
        moving: Some(MovingKeys {
            holders: units(previous),
            placed_by: Some(ResolvedParametrizerPartitions::Direct(current)),
        }),
        excluded: Vec::new(),
    }
}

fn visited_key(number: u8, visit: KeyVisit) -> VisitedKey {
    VisitedKey {
        position: pos(number),
        fingerprint: fingerprint(number),
        visit,
    }
}

fn visit(holder: u32, keys: &[u8]) -> HolderVisit {
    HolderVisit {
        holder: Unit::partition(holder),
        start: HolderStart {
            lineage: CheckpointLineage::new(1),
            sequence: 1,
        },
        keys: keys
            .iter()
            .map(|number| visited_key(*number, KeyVisit::Settled))
            .collect(),
    }
}

/// A step in which the units of `holders` visit the keys they hold outside their partition.
fn holding(holders: &[u32], after: Option<u8>) -> Option<Vec<UnitRun>> {
    let mut runs = Vec::new();
    for holder in holders {
        runs.push(UnitRun {
            unit: Unit::partition(*holder),
            scope: StateChangeScope::Misplaced {
                after: after.map(pos),
            },
        });
    }
    Some(runs)
}

/// A step in which units change the keys that are their own, each told of some visits.
fn owning(
    after: Option<u8>,
    through: Option<u8>,
    told: Vec<Vec<HolderVisit>>,
) -> Option<Vec<UnitRun>> {
    let homes = u16::try_from(told.len()).assured("a test has a handful of units");
    let mut runs = Vec::new();
    for (unit, visits) in units(homes).into_iter().zip(told) {
        runs.push(UnitRun {
            unit,
            scope: StateChangeScope::Placed {
                after: after.map(pos),
                through: through.map(pos),
                visits,
                confirmed: None,
            },
        });
    }
    Some(runs)
}

fn all_finish(rounds: &mut ChangeRounds, count: u16) {
    for unit in units(count) {
        rounds.finished(unit);
    }
}

#[test]
fn units_whose_keys_stay_run_once_over_all_their_branches() {
    let selected = TargetUnits {
        homes: units(2),
        ..TargetUnits::default()
    };
    let mut rounds = ChangeRounds::over(&selected, 8, VISITED_BYTES_MAX);

    assert_eq!(
        rounds.next_step(),
        owning(None, None, vec![Vec::new(), Vec::new()])
    );
    assert!(!rounds.is_done_in(Unit::partition(0)));
    rounds.finished(Unit::partition(0));
    assert!(rounds.is_done_in(Unit::partition(0)));
    assert!(!rounds.is_done_in(Unit::partition(1)));
    rounds.refused(Unit::partition(1));
    assert!(rounds.is_done_in(Unit::partition(1)));
    assert_eq!(rounds.next_step(), None);
}

#[test]
fn a_statement_without_units_has_no_step() {
    let mut rounds = ChangeRounds::over(&TargetUnits::default(), 8, VISITED_BYTES_MAX);
    assert_eq!(rounds.next_step(), None);
}

#[test]
fn each_range_of_keys_is_done_where_they_are_held_before_the_units_they_belong_in() {
    let mut rounds = ChangeRounds::over(&moving(2, nonzero!(4_u16)), 8, VISITED_BYTES_MAX);

    assert_eq!(rounds.next_step(), holding(&[0, 1], None));
    rounds.visited(Unit::partition(0), visit(0, &[2, 6]), Some(pos(6)));
    rounds.visited(Unit::partition(1), visit(1, &[3, 7, 11]), None);

    // Partition 1 went on to its last key, but partition 0 only told of the keys up to 6.
    assert_eq!(
        rounds.next_step(),
        owning(
            None,
            Some(6),
            vec![
                Vec::new(),
                Vec::new(),
                vec![visit(0, &[2, 6])],
                vec![visit(1, &[3])],
            ]
        )
    );
    all_finish(&mut rounds, 4);
    assert!(!rounds.is_done_in(Unit::partition(3)));

    assert_eq!(rounds.next_step(), holding(&[0], Some(6)));
    rounds.finished(Unit::partition(0));

    assert_eq!(
        rounds.next_step(),
        owning(
            Some(6),
            None,
            vec![Vec::new(), Vec::new(), Vec::new(), vec![visit(1, &[7, 11])],]
        )
    );
    all_finish(&mut rounds, 4);
    for unit in units(4) {
        assert!(rounds.is_done_in(unit));
    }
    assert_eq!(rounds.next_step(), None);
}

#[test]
fn a_unit_that_only_holds_keys_is_done_once_it_visited_its_last_one() {
    let mut rounds = ChangeRounds::over(&moving(4, nonzero!(2_u16)), 8, VISITED_BYTES_MAX);

    assert_eq!(rounds.next_step(), holding(&[0, 1, 2, 3], None));
    rounds.visited(Unit::partition(2), visit(2, &[2]), None);
    rounds.visited(Unit::partition(3), visit(3, &[3]), Some(pos(3)));
    assert!(rounds.is_done_in(Unit::partition(2)));
    assert!(!rounds.is_done_in(Unit::partition(3)));
    rounds.finished(Unit::partition(3));
    assert!(rounds.is_done_in(Unit::partition(3)));
    assert!(
        !rounds.is_done_in(Unit::partition(0)),
        "the unit has its own keys to change, whatever it held for others"
    );
}

#[test]
fn a_range_ends_before_more_visits_than_one_step_carries() {
    let mut rounds = ChangeRounds::over(&moving(2, nonzero!(4_u16)), 2, VISITED_BYTES_MAX);

    assert_eq!(rounds.next_step(), holding(&[0, 1], None));
    rounds.visited(Unit::partition(0), visit(0, &[2, 6]), None);
    rounds.visited(Unit::partition(1), visit(1, &[3, 7]), None);

    assert_eq!(
        rounds.next_step(),
        owning(
            None,
            Some(3),
            vec![
                Vec::new(),
                Vec::new(),
                vec![visit(0, &[2])],
                vec![visit(1, &[3])],
            ]
        )
    );
    all_finish(&mut rounds, 4);
    assert_eq!(
        rounds.next_step(),
        owning(
            Some(3),
            None,
            vec![
                Vec::new(),
                Vec::new(),
                vec![visit(0, &[6])],
                vec![visit(1, &[7])],
            ]
        )
    );
}

#[test]
fn a_range_ends_before_more_visit_bytes_than_one_step_carries() {
    let one_key_bytes = visited_key(2, KeyVisit::Settled).budget_bytes();
    let mut rounds = ChangeRounds::over(&moving(2, nonzero!(4_u16)), 8, one_key_bytes * 2);

    assert_eq!(rounds.next_step(), holding(&[0, 1], None));
    rounds.visited(Unit::partition(0), visit(0, &[2, 6]), None);
    rounds.visited(Unit::partition(1), visit(1, &[3, 7]), None);

    assert_eq!(
        rounds.next_step(),
        owning(
            None,
            Some(3),
            vec![
                Vec::new(),
                Vec::new(),
                vec![visit(0, &[2])],
                vec![visit(1, &[3])],
            ]
        )
    );
    all_finish(&mut rounds, 4);
    assert_eq!(
        rounds.next_step(),
        owning(
            Some(3),
            None,
            vec![
                Vec::new(),
                Vec::new(),
                vec![visit(0, &[6])],
                vec![visit(1, &[7])],
            ]
        )
    );
}

#[test]
fn all_visits_of_one_key_go_into_the_same_step() {
    let visits = |keys: &[u8]| vec![visit(0, keys), visit(1, keys), visit(2, keys)];
    for (most_visits, first, rest) in [
        // The key alone has more visits than a step carries.
        (2, Some(1), Some(5)),
        // Its last visits would not fit any more.
        (4, Some(1), None),
        (6, None, None),
    ] {
        let mut rounds =
            ChangeRounds::over(&moving(3, nonzero!(1_u16)), most_visits, VISITED_BYTES_MAX);
        assert_eq!(rounds.next_step(), holding(&[0, 1, 2], None));
        for holder in 0..3 {
            rounds.visited(Unit::partition(holder), visit(holder, &[1, 5]), None);
        }
        let Some(first) = first else {
            assert_eq!(
                rounds.next_step(),
                owning(None, None, vec![visits(&[1, 5])])
            );
            continue;
        };
        assert_eq!(
            rounds.next_step(),
            owning(None, Some(first), vec![visits(&[1])])
        );
        assert_eq!(
            rounds.next_step(),
            owning(Some(first), rest, vec![visits(&[5])])
        );
    }
}

#[test]
fn a_unit_that_refuses_takes_no_further_part_but_its_visits_stand() {
    let mut rounds = ChangeRounds::over(&moving(2, nonzero!(4_u16)), 8, VISITED_BYTES_MAX);

    assert_eq!(rounds.next_step(), holding(&[0, 1], None));
    rounds.visited(Unit::partition(0), visit(0, &[2, 6, 10]), None);
    rounds.visited(Unit::partition(1), visit(1, &[3]), Some(pos(3)));

    assert_eq!(
        rounds.next_step(),
        owning(
            None,
            Some(3),
            vec![
                Vec::new(),
                Vec::new(),
                vec![visit(0, &[2])],
                vec![visit(1, &[3])],
            ]
        )
    );
    rounds.refused(Unit::partition(0));
    assert!(rounds.is_done_in(Unit::partition(0)));

    assert_eq!(rounds.next_step(), holding(&[1], Some(3)));
    rounds.refused(Unit::partition(1));

    let last = rounds.next_step().unwrap_or_default();
    let units = last.iter().map(|run| run.unit).collect::<Vec<_>>();
    assert_eq!(units, [Unit::partition(2), Unit::partition(3)]);
    assert_eq!(
        last[0].scope,
        StateChangeScope::Placed {
            after: Some(pos(3)),
            through: None,
            visits: vec![visit(0, &[6, 10])],
            confirmed: None,
        }
    );
}

/// The owners of a unit's branch tables confirm them for the statement in the unit's first step.
/// Each later step tells the unit so, and only that unit.
#[test]
fn a_unit_is_told_in_every_later_step_which_tables_it_had_confirmed() {
    let confirmed = |task| ConfirmedBranchTables {
        task: UnitTaskId::new([task; 16]),
        partitions: ConfirmedPartitions::EachInChange,
    };
    let told = |step: Option<Vec<UnitRun>>| {
        let mut told = Vec::new();
        for run in step.assured("the statement has another step") {
            told.push(run.scope.confirmed());
        }
        told
    };
    let mut rounds = ChangeRounds::over(&moving(2, nonzero!(2_u16)), 8, VISITED_BYTES_MAX);

    assert_eq!(rounds.next_step(), holding(&[0, 1], None));
    rounds.visited(Unit::partition(0), visit(0, &[1]), Some(pos(1)));
    rounds.finished(Unit::partition(1));
    assert_eq!(told(rounds.next_step()), [None, None]);
    rounds.confirmed(Unit::partition(1), confirmed(1));
    all_finish(&mut rounds, 2);

    assert_eq!(rounds.next_step(), holding(&[0], Some(1)));
    rounds.visited(Unit::partition(0), visit(0, &[3]), Some(pos(3)));
    assert_eq!(told(rounds.next_step()), [None, Some(confirmed(1))]);
    // The unit has another task by now, and that one had the tables confirmed for itself.
    rounds.confirmed(Unit::partition(1), confirmed(2));
    rounds.confirmed(Unit::partition(0), confirmed(3));
    all_finish(&mut rounds, 2);

    assert_eq!(rounds.next_step(), holding(&[0], Some(3)));
    rounds.finished(Unit::partition(0));
    assert_eq!(
        told(rounds.next_step()),
        [Some(confirmed(3)), Some(confirmed(2))]
    );
}

#[test]
fn units_that_hold_keys_go_on_when_no_unit_takes_the_keys() {
    let mut rounds = ChangeRounds::over(&moving(2, nonzero!(1_u16)), 8, VISITED_BYTES_MAX);

    assert_eq!(rounds.next_step(), holding(&[0, 1], None));
    rounds.finished(Unit::partition(0));
    rounds.visited(Unit::partition(1), visit(1, &[1]), Some(pos(1)));
    assert_eq!(
        rounds.next_step(),
        owning(None, Some(1), vec![vec![visit(1, &[1])]])
    );
    rounds.refused(Unit::SINGLE);

    assert_eq!(rounds.next_step(), holding(&[1], Some(1)));
    rounds.visited(Unit::partition(1), visit(1, &[3]), None);
    assert_eq!(rounds.next_step(), None);
    assert!(rounds.is_done_in(Unit::partition(1)));
}

#[test]
fn a_key_whose_unit_only_a_record_tells_is_told_to_every_unit() {
    let mut selected = moving(2, nonzero!(3_u16));
    if let Some(moving) = &mut selected.moving {
        moving.placed_by = None;
    }
    let mut rounds = ChangeRounds::over(&selected, 8, VISITED_BYTES_MAX);

    assert_eq!(rounds.next_step(), holding(&[0, 1], None));
    rounds.visited(Unit::partition(0), visit(0, &[4]), None);
    rounds.finished(Unit::partition(1));
    let told = vec![visit(0, &[4])];
    assert_eq!(
        rounds.next_step(),
        owning(None, None, vec![told.clone(), told.clone(), told])
    );
}

/// The units of a graph node as a statement finds them.
struct Units<'a> {
    entropy: Entropy<'a>,
    selected: TargetUnits,
    most_visits: usize,
    most_visit_bytes: usize,
    /// The keys each unit still holds outside their partition.
    held: BTreeMap<Unit, BTreeSet<u8>>,
    refused: BTreeSet<Unit>,
    /// What each unit said of its keys, for every key that was not told to the key's own unit.
    untold: BTreeMap<Unit, BTreeMap<u8, KeyVisit>>,
    /// The statement is done with the keys up to this one.
    done: Option<BranchKeyPosition>,
    /// Whether the last keys had their turn.
    is_over: bool,
}

impl<'a> Units<'a> {
    fn arbitrary(bytes: &'a [u8]) -> Self {
        let mut entropy = Entropy::new(bytes);
        let current = NonZeroU16::new(u16::from(entropy.byte() % 5)).unwrap_or(nonzero!(5_u16));
        let mut selected = moving(u16::from(entropy.byte() % 5), current);
        let mut held = BTreeMap::new();
        if let Some(moving) = &mut selected.moving {
            for holder in &moving.holders {
                let mut keys = BTreeSet::new();
                for _ in 0..entropy.count(9) {
                    keys.insert(entropy.byte() % 32);
                }
                held.insert(*holder, keys);
            }
            if entropy.flag() {
                moving.placed_by = None;
            }
        }
        let most_visits = entropy.positive_count(nonzero!(7_usize));
        let one_key_bytes = visited_key(0, KeyVisit::Settled).budget_bytes();
        let most_visit_bytes = one_key_bytes * entropy.positive_count(nonzero!(7_usize));
        Self {
            entropy,
            selected,
            most_visits,
            most_visit_bytes,
            held,
            refused: BTreeSet::new(),
            untold: BTreeMap::new(),
            done: None,
            is_over: false,
        }
    }

    /// The units that take keys over and did not refuse the change.
    fn homes(&self) -> BTreeSet<Unit> {
        let mut homes = self.selected.homes.iter().copied().collect::<BTreeSet<_>>();
        homes.retain(|home| !self.refused.contains(home));
        homes
    }

    /// Goes on behind `after` when no unit is left that would change the keys before it.
    fn pass_over(&mut self, after: Option<&BranchKeyPosition>) {
        if self.homes().is_empty() {
            assert!(after >= self.done.as_ref(), "the statement never goes back");
            self.done = after.cloned();
        }
    }

    /// Answers for `unit`, which visits its next keys behind `after`.
    fn visit(&mut self, rounds: &mut ChangeRounds, unit: Unit, after: Option<&BranchKeyPosition>) {
        assert_eq!(
            after,
            self.done.as_ref(),
            "a unit is asked for the keys that come next"
        );
        assert!(!self.refused.contains(&unit));
        if self.entropy.byte() % 16 == 1 {
            self.refused.insert(unit);
            rounds.refused(unit);
            return;
        }
        // Keys leave the unit meanwhile, whether they had their turn or not.
        if self.entropy.byte() % 4 == 1
            && let Some(keys) = self.held.get_mut(&unit)
        {
            keys.pop_last();
        }
        let untold = self.untold.entry(unit).or_default();
        let mut keys = Vec::new();
        let mut follows = false;
        let page = self.entropy.positive_count(nonzero!(4_usize));
        for number in self.held.get(&unit).into_iter().flatten() {
            let position = pos(*number);
            if after.is_some_and(|after| &position <= after) {
                continue;
            }
            if keys.len() == page {
                follows = true;
                break;
            }
            let visit = if self.entropy.flag() {
                KeyVisit::Settled
            } else {
                KeyVisit::Left
            };
            keys.push(visited_key(*number, visit));
            untold.insert(*number, visit);
        }
        let Some(last) = keys.last().cloned() else {
            rounds.finished(unit);
            return;
        };
        let visit = HolderVisit {
            keys,
            ..visit_of(unit)
        };
        rounds.visited(unit, visit, follows.then_some(last.position));
    }

    /// Checks a step in which `runs` change the keys of one range in the units they belong in.
    fn change(&mut self, rounds: &mut ChangeRounds, runs: Vec<UnitRun>) {
        let mut range: Option<Option<BranchKeyPosition>> = None;
        let mut asked = BTreeSet::new();
        for run in &runs {
            let StateChangeScope::Placed { after, through, .. } = &run.scope else {
                panic!("the units of a step do the same kind of work: {runs:?}");
            };
            assert_eq!(after, &self.done, "a range begins where the last one ended");
            assert_eq!(range.get_or_insert_with(|| through.clone()), through);
            assert!(asked.insert(run.unit));
        }
        assert_eq!(asked, self.homes());
        let through = range.flatten();
        let expected = self.told(through.as_ref());
        for run in runs {
            let StateChangeScope::Placed { visits, .. } = run.scope else {
                return;
            };
            assert_eq!(Some(&visits), expected.get(&run.unit), "{:?}", run.unit);
            if self.entropy.byte() % 32 == 1 {
                self.refused.insert(run.unit);
                rounds.refused(run.unit);
            } else {
                rounds.finished(run.unit);
            }
        }
        self.done = through;
        self.is_over = self.done.is_none();
    }

    /// What each unit has to be told of the keys up to `through`, which leave the untold ones.
    fn told(&mut self, through: Option<&BranchKeyPosition>) -> BTreeMap<Unit, Vec<HolderVisit>> {
        let done = self.done.clone();
        let is_within = |number: u8| through.is_none_or(|through| &pos(number) <= through);
        let placed_by = match &self.selected.moving {
            Some(moving) => moving.placed_by,
            None => None,
        };
        let mut keys = BTreeSet::new();
        let mut count = 0usize;
        let mut total_bytes = 0usize;
        let mut told = BTreeMap::new();
        for home in &self.selected.homes {
            told.insert(*home, Vec::new());
        }
        for (holder, held) in &self.held {
            let answered = self.untold.remove(holder).unwrap_or_default();
            if !self.refused.contains(holder) {
                for number in held {
                    let is_new = done.as_ref().is_none_or(|done| &pos(*number) > done);
                    assert!(
                        !(is_new && is_within(*number)) || answered.contains_key(number),
                        "key {number} of {holder:?} did not have its turn there first"
                    );
                }
            }
            let mut within = Vec::new();
            let mut beyond = BTreeMap::new();
            for (number, visit) in answered {
                if is_within(number) {
                    let item = visited_key(number, visit);
                    total_bytes += item.budget_bytes();
                    within.push(item);
                    keys.insert(number);
                    count += 1;
                } else {
                    beyond.insert(number, visit);
                }
            }
            self.untold.insert(*holder, beyond);
            for (home, visits) in &mut told {
                let mut own = within.clone();
                if let Some(partitions) = placed_by {
                    own.retain(|key| partitions.unit_of(key.fingerprint.partition_seed()) == *home);
                }
                if !own.is_empty() {
                    visits.push(HolderVisit {
                        keys: own,
                        ..visit_of(*holder)
                    });
                }
            }
        }
        assert!(
            (count <= self.most_visits && total_bytes <= self.most_visit_bytes) || keys.len() == 1,
            "a step carries {count} visits ({total_bytes} bytes) of {} keys",
            keys.len()
        );
        told
    }
}

/// A visit of no key in `holder`.
fn visit_of(holder: Unit) -> HolderVisit {
    HolderVisit {
        holder,
        ..visit(0, &[])
    }
}

/// Every key has its turn in each unit that holds it outside its partition before it has its turn
/// in its own unit, which is told once of everything that was done with the key before.
#[test]
fn bolero_every_key_has_its_turn_where_it_is_held_and_then_in_its_own_unit() {
    bolero::check!()
        .with_iterations(512)
        .with_max_len(192)
        .for_each(|bytes: &[u8]| {
            let mut units = Units::arbitrary(bytes);
            let mut rounds =
                ChangeRounds::over(&units.selected, units.most_visits, units.most_visit_bytes);
            // Each unit has at most nine keys, so more steps than this do not come to an end.
            for _ in 0..200 {
                let Some(runs) = rounds.next_step() else {
                    assert!(units.is_over || units.homes().is_empty());
                    for unit in units.selected.selected() {
                        assert!(rounds.is_done_in(unit), "{unit:?} has work left");
                    }
                    return;
                };
                assert!(!runs.is_empty(), "a step has work for some unit");
                let after = match &runs[0].scope {
                    StateChangeScope::Misplaced { after } => after.clone(),
                    StateChangeScope::Placed { .. } => {
                        units.change(&mut rounds, runs);
                        continue;
                    }
                };
                units.pass_over(after.as_ref());
                for run in runs {
                    assert_eq!(
                        run.scope,
                        StateChangeScope::Misplaced {
                            after: after.clone()
                        }
                    );
                    units.visit(&mut rounds, run.unit, after.as_ref());
                }
            }
            panic!("the statement comes to no end");
        });
}
