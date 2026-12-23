//! Which units of an entity a read of its state table asks, and in which order.
//!
//! Layer: decisions.
//! - **Owns.** The lanes a state table is read in, the units that can hold the branches of a lane
//!   while keys move between partitions, and which of several copies of a branch counts.
//! - **Depends on.** Execution units, partition layouts and epochs, and the copies of its keys a
//!   unit can be asked for.
//! - **Must not know.** Where a unit runs, how its page is fetched, a branch key's values, rows or
//!   time.
//!
//! A table is read partition by partition, and one unit answers for each. While the partition
//! count of its parametrizer changes, a branch can still be in the unit that had it before. A lane
//! then has several sources: first the units a branch can come from, and after them the unit it
//! goes to. A unit has a branch installed before the unit that had it forgets it, so a branch that
//! moves while the lane is read is found in at least one of them.
//!
//! The partition an inherited key goes to is known only once its external system sends the key
//! again. Such a table has no lane of its own for each partition while keys move: it is one lane
//! over all of its units, in the order of the keys alone.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::BTreeSet;

use nervix_interconnect::StateTableCopies;
use nervix_models::{
    PartitionEpochNumber, PartitionSeed, ResolvedParametrizerPartitions, StateTableLane, Unit,
};

use crate::application::observation::state_table_plan::PartitionLookup;

/// How an entity's branches are divided among its units at one committed revision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TablePartitions {
    /// The partition epoch of the entity's parametrizer, and the first epoch for an entity whose
    /// state no parametrizer divides.
    pub(super) epoch: PartitionEpochNumber,
    pub(super) keys: KeyMovement,
}

/// Whether an entity's branches are moving between its units.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum KeyMovement {
    /// Every branch is in the unit it belongs to.
    Settled,
    /// The partition count changed from `previous` to `current`, and a branch can still be in the
    /// unit that had it before.
    Moving {
        previous: ResolvedParametrizerPartitions,
        current: ResolvedParametrizerPartitions,
        /// Whether the domain runs. The units of a stopped domain keep no account of the keys they
        /// wait to hand over.
        running: bool,
    },
}

/// One stretch of a table that is read in key order, and the units that can hold its branches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Lane {
    pub(super) id: StateTableLane,
    /// Never empty for a lane of an entity that has units. A branch that is in several of them
    /// counts once.
    pub(super) sources: Vec<LaneSource>,
}

/// One unit of a lane, and which copies of its keys belong to the lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct LaneSource {
    pub(super) unit: Unit,
    pub(super) copies: StateTableCopies,
}

/// Where and when the copy of a branch began, as its key says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CopyOrigin {
    /// The partition epoch the copy began in. A key that a parametrizer places itself does not say.
    pub(super) epoch: PartitionEpochNumber,
    /// What the partition layouts divide the key by.
    pub(super) seed: PartitionSeed,
}

/// How much one copy of a branch counts among the copies a lane finds. The highest one is the
/// branch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum CopyRank {
    /// The copy is in the unit that had it before the count changed. A copy of a later epoch is
    /// newer, and of two from one epoch the one that is where it belongs counts.
    Waiting {
        epoch: PartitionEpochNumber,
        belongs: Option<Unit>,
    },
    /// Input of the current epoch has moved the branch to this unit.
    Claimed { unit: Unit },
}

impl TablePartitions {
    /// The lanes of a table whose entity is scheduled as `units`, in the order they are read.
    ///
    /// A condition that selects one partition leaves out the others. That holds only while every
    /// branch is where it belongs, since the partition a row names is the one it was read from. A
    /// read that `resumed` in the one lane of an inherited table keeps to that lane after the keys
    /// have settled.
    pub(super) fn lanes(
        self,
        units: &BTreeSet<Unit>,
        partition: PartitionLookup,
        resumed: Option<StateTableLane>,
    ) -> Vec<Lane> {
        match self.keys {
            KeyMovement::Moving {
                previous,
                current,
                running,
            } if previous.is_inherited() || current.is_inherited() => {
                let copies: &[StateTableCopies] = if running {
                    &[StateTableCopies::AwaitingClaim, StateTableCopies::Claimed]
                } else {
                    &[StateTableCopies::Held]
                };
                vec![Lane::merged(units, copies)]
            }
            KeyMovement::Moving {
                previous, current, ..
            } => {
                let mut lanes = Vec::new();
                for target in current.units() {
                    lanes.push(Lane::of_partition(units, previous, current, target));
                }
                lanes
            }
            KeyMovement::Settled if resumed == Some(StateTableLane::Merged) => {
                vec![Lane::merged(units, &[StateTableCopies::Held])]
            }
            KeyMovement::Settled => {
                let mut lanes = Vec::new();
                for &unit in units {
                    if partition.matches_unit(unit) {
                        lanes.push(Lane {
                            id: StateTableLane::Unit(unit),
                            sources: vec![LaneSource {
                                unit,
                                copies: StateTableCopies::Held,
                            }],
                        });
                    }
                }
                lanes
            }
        }
    }
}

impl Lane {
    /// The one lane of a table whose keys name no unit they go to. Each of `copies` is asked of
    /// every unit before the next.
    fn merged(units: &BTreeSet<Unit>, copies: &[StateTableCopies]) -> Self {
        let mut sources = Vec::new();
        for &copies in copies {
            for &unit in units {
                sources.push(LaneSource { unit, copies });
            }
        }
        Self {
            id: StateTableLane::Merged,
            sources,
        }
    }

    /// The lane of the keys that `current` places in `target`, which a unit of `previous` can still
    /// hold.
    fn of_partition(
        units: &BTreeSet<Unit>,
        previous: ResolvedParametrizerPartitions,
        current: ResolvedParametrizerPartitions,
        target: Unit,
    ) -> Self {
        let copies = StateTableCopies::PlacedIn(target);
        let mut sources = Vec::new();
        for unit in previous.units() {
            let holds = unit != target && units.contains(&unit);
            if holds && previous.may_move(unit, current, target) {
                sources.push(LaneSource { unit, copies });
            }
        }
        sources.push(LaneSource {
            unit: target,
            copies,
        });
        Self {
            id: StateTableLane::Unit(target),
            sources,
        }
    }

    /// Whether a branch can be found more than once in the lane, so that each unit has to name
    /// every branch it holds, also one none of whose rows it answers with.
    pub(super) fn names_every_branch(&self) -> bool {
        self.sources.len() > 1
    }
}

impl LaneSource {
    /// How much a copy of a branch counts that began at `origin` and that this unit answers with.
    pub(super) fn rank(self, partitions: TablePartitions, origin: CopyOrigin) -> CopyRank {
        match self.copies {
            StateTableCopies::Claimed => CopyRank::Claimed { unit: self.unit },
            StateTableCopies::PlacedIn(target) if target == self.unit => {
                CopyRank::Claimed { unit: self.unit }
            }
            StateTableCopies::PlacedIn(_) => CopyRank::Waiting {
                epoch: origin.epoch,
                belongs: None,
            },
            StateTableCopies::Held | StateTableCopies::AwaitingClaim => {
                let belongs = match partitions.keys {
                    KeyMovement::Settled => true,
                    KeyMovement::Moving { current, .. } => {
                        current.unit_of(origin.seed) == self.unit
                    }
                };
                CopyRank::Waiting {
                    epoch: origin.epoch,
                    belongs: belongs.then_some(self.unit),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU16;

    use meticulous::OptionExt as _;

    use super::*;

    fn direct(count: u16) -> ResolvedParametrizerPartitions {
        ResolvedParametrizerPartitions::Direct(
            NonZeroU16::new(count).assured("test counts are positive"),
        )
    }

    fn inherited(count: u16) -> ResolvedParametrizerPartitions {
        ResolvedParametrizerPartitions::Inherited(
            NonZeroU16::new(count).assured("test counts are positive"),
        )
    }

    fn partitions(count: u32) -> BTreeSet<Unit> {
        (0..count).map(Unit::partition).collect()
    }

    fn seed(number: u64) -> PartitionSeed {
        PartitionSeed::from_le_bytes(number.to_le_bytes())
    }

    fn settled() -> TablePartitions {
        TablePartitions {
            epoch: PartitionEpochNumber::FIRST,
            keys: KeyMovement::Settled,
        }
    }

    fn moving(
        previous: ResolvedParametrizerPartitions,
        current: ResolvedParametrizerPartitions,
        running: bool,
    ) -> TablePartitions {
        TablePartitions {
            epoch: PartitionEpochNumber::FIRST.next(),
            keys: KeyMovement::Moving {
                previous,
                current,
                running,
            },
        }
    }

    /// The units each lane asks, by the lanes' order.
    fn asked(lanes: &[Lane]) -> Vec<(StateTableLane, Vec<LaneSource>)> {
        lanes
            .iter()
            .map(|lane| (lane.id, lane.sources.clone()))
            .collect()
    }

    fn source(unit: Unit, copies: StateTableCopies) -> LaneSource {
        LaneSource { unit, copies }
    }

    #[test]
    fn settled_keys_are_read_one_partition_after_the_other() {
        let lanes = settled().lanes(&partitions(12), PartitionLookup::All, None);
        let expected: Vec<_> = (0..12)
            .map(Unit::partition)
            .map(|unit| {
                (
                    StateTableLane::Unit(unit),
                    vec![source(unit, StateTableCopies::Held)],
                )
            })
            .collect();
        assert_eq!(asked(&lanes), expected);
        assert!(lanes.iter().all(|lane| !lane.names_every_branch()));
    }

    #[test]
    fn a_condition_on_the_partition_leaves_out_the_others() {
        let lanes = settled().lanes(&partitions(4), PartitionLookup::Only(2), None);
        assert_eq!(
            asked(&lanes),
            vec![(
                StateTableLane::Unit(Unit::partition(2)),
                vec![source(Unit::partition(2), StateTableCopies::Held)],
            )]
        );
        let single = BTreeSet::from([Unit::SINGLE]);
        assert!(
            settled()
                .lanes(&single, PartitionLookup::Only(1), None)
                .is_empty()
        );
        assert!(
            settled()
                .lanes(&partitions(4), PartitionLookup::Empty, None)
                .is_empty()
        );
    }

    #[test]
    fn a_moving_branch_is_looked_for_where_it_was_before_where_it_goes() {
        let grown = moving(direct(4), direct(8), true);
        let lanes = grown.lanes(&partitions(8), PartitionLookup::All, None);
        assert_eq!(lanes.len(), 8);
        // Partition 5 of 8 takes its keys from partition 1 of 4.
        let copies = StateTableCopies::PlacedIn(Unit::partition(5));
        assert_eq!(
            lanes[5],
            Lane {
                id: StateTableLane::Unit(Unit::partition(5)),
                sources: vec![
                    source(Unit::partition(1), copies),
                    source(Unit::partition(5), copies),
                ],
            }
        );
        assert!(lanes[5].names_every_branch());
        // The keys that stay in partition 1 can be nowhere else.
        let copies = StateTableCopies::PlacedIn(Unit::partition(1));
        assert_eq!(lanes[1].sources, vec![source(Unit::partition(1), copies)]);
        assert!(!lanes[1].names_every_branch());

        let shrunk = moving(direct(8), direct(4), true);
        let lanes = shrunk.lanes(&partitions(8), PartitionLookup::All, None);
        assert_eq!(lanes.len(), 4);
        assert_eq!(
            lanes[1].sources,
            vec![
                source(Unit::partition(5), copies),
                source(Unit::partition(1), copies),
            ]
        );
    }

    #[test]
    fn a_unit_the_schedule_no_longer_has_is_not_asked() {
        let shrunk = moving(direct(8), direct(4), true);
        let lanes = shrunk.lanes(&partitions(4), PartitionLookup::All, None);
        let copies = StateTableCopies::PlacedIn(Unit::partition(1));
        assert_eq!(lanes[1].sources, vec![source(Unit::partition(1), copies)]);
    }

    #[test]
    fn the_first_partitions_take_their_keys_from_the_single_unit() {
        let mut units = partitions(3);
        units.insert(Unit::SINGLE);
        let lanes = moving(direct(1), direct(3), true).lanes(&units, PartitionLookup::All, None);
        for (index, lane) in (0..3).zip(&lanes) {
            let target = Unit::partition(index);
            let copies = StateTableCopies::PlacedIn(target);
            assert_eq!(
                lane.sources,
                vec![source(Unit::SINGLE, copies), source(target, copies)]
            );
        }
    }

    #[test]
    fn moving_inherited_keys_are_one_lane_that_ends_with_the_claimed_copies() {
        let grown = moving(inherited(1), inherited(2), true);
        let mut units = partitions(2);
        units.insert(Unit::SINGLE);
        let waiting = StateTableCopies::AwaitingClaim;
        let claimed = StateTableCopies::Claimed;
        let lanes = grown.lanes(&units, PartitionLookup::All, None);
        assert_eq!(
            asked(&lanes),
            vec![(
                StateTableLane::Merged,
                vec![
                    source(Unit::SINGLE, waiting),
                    source(Unit::partition(0), waiting),
                    source(Unit::partition(1), waiting),
                    source(Unit::SINGLE, claimed),
                    source(Unit::partition(0), claimed),
                    source(Unit::partition(1), claimed),
                ],
            )]
        );

        let stopped = moving(inherited(1), inherited(2), false);
        let lanes = stopped.lanes(&units, PartitionLookup::All, None);
        assert_eq!(lanes.len(), 1);
        let asked: Vec<_> = lanes[0].sources.iter().map(|source| source.unit).collect();
        assert_eq!(asked, units.iter().copied().collect::<Vec<_>>());
        assert!(
            lanes[0]
                .sources
                .iter()
                .all(|source| source.copies == StateTableCopies::Held)
        );
    }

    #[test]
    fn a_read_that_began_in_the_one_lane_ends_in_it() {
        let lanes = settled().lanes(
            &partitions(3),
            PartitionLookup::All,
            Some(StateTableLane::Merged),
        );
        assert_eq!(lanes.len(), 1);
        assert_eq!(lanes[0].id, StateTableLane::Merged);
        assert_eq!(lanes[0].sources.len(), 3);
    }

    #[test]
    fn the_copy_input_has_claimed_counts_before_any_other() {
        let grown = moving(direct(4), direct(8), true);
        let origin = CopyOrigin {
            epoch: PartitionEpochNumber::FIRST,
            seed: seed(13),
        };
        let copies = StateTableCopies::PlacedIn(Unit::partition(5));
        let before = source(Unit::partition(1), copies).rank(grown, origin);
        let claimed = source(Unit::partition(5), copies).rank(grown, origin);
        assert!(claimed > before);
    }

    #[test]
    fn the_later_unclaimed_copy_counts_and_then_the_one_where_it_belongs() {
        let grown = moving(inherited(2), inherited(4), true);
        let waiting = |unit, epoch, number| {
            source(Unit::partition(unit), StateTableCopies::AwaitingClaim).rank(
                grown,
                CopyOrigin {
                    epoch,
                    seed: seed(number),
                },
            )
        };
        let first = PartitionEpochNumber::FIRST;
        let second = first.next();
        assert!(waiting(0, second, 1) > waiting(1, first, 1));
        assert!(waiting(1, first, 1) > waiting(3, first, 1));
        // Nothing says which of two copies counts that are equally old and both out of place.
        assert_eq!(waiting(0, first, 1), waiting(3, first, 1));
        let claimed = source(Unit::partition(0), StateTableCopies::Claimed).rank(
            grown,
            CopyOrigin {
                epoch: first,
                seed: seed(1),
            },
        );
        assert!(claimed > waiting(1, second, 1));
    }
}
