//! Which units of an entity a read of its state table asks, and in which order.
//!
//! Layer: decisions.
//! - **Owns.** The lanes a state table is read in, the units that can hold the branches of a lane
//!   while keys move between partitions, which of several copies of a branch counts, and the lanes
//!   a continued read has left.
//! - **Depends on.** The committed schedule, execution units, partition layouts and epochs, and the
//!   copies of its keys a unit can be asked for.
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
    DomainSchedule, InheritedPartitionOrigin, PartitionEpochNumber, PartitionSeed,
    ResolvedParametrizerPartitions, ScheduledNode, StatePartitioning, StateTableBranchPosition,
    StateTableLane, StateTablePosition, StateTableReach, Unit,
};

use crate::application::observation::state_table_plan::PartitionLookup;

/// How an entity's branches are divided among its units at one committed revision, and whether
/// they are moving between them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TablePartitions {
    /// Every branch is in the unit it belongs to.
    Settled(StatePartitioning),
    /// The partition count changed from `previous` to `current`, which began `epoch`, and a branch
    /// can still be in the unit that had it before.
    Moving {
        epoch: PartitionEpochNumber,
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
    /// Never empty in a lane that a read has left. A branch that is in several of them counts once.
    pub(super) sources: Vec<LaneSource>,
}

/// The lanes a read has not come to the end of, in the order they are read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct UnreadLanes {
    pub(super) lanes: Vec<Lane>,
    /// Where the read continues in the first of them, or nothing when it begins there.
    pub(super) after: Option<StateTableBranchPosition>,
}

/// One unit of a lane, and which copies of its keys belong to the lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct LaneSource {
    pub(super) unit: Unit,
    pub(super) copies: StateTableCopies,
}

/// Where the copy of a branch began, as its key says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CopyOrigin {
    /// What a parametrizer that places its keys itself divides the key by.
    pub(super) seed: PartitionSeed,
    /// The partition an external system placed the key in, and the epoch it did so in. Nothing for
    /// a key that its parametrizer placed.
    pub(super) inherited: Option<InheritedPartitionOrigin>,
}

/// How much one copy of a branch counts among the copies a lane finds. The highest one is the
/// branch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum CopyRank {
    /// The copy is in a unit that had it before the count changed. One that an external system
    /// placed in a later epoch is newer, and of two from one epoch the one that is where it belongs
    /// counts. Where both are, because the system sent the key to two of its partitions, the one in
    /// the partition with the higher number does. Nothing else counts where the parametrizer now
    /// places the keys itself.
    Waiting {
        epoch: Option<PartitionEpochNumber>,
        belongs: Option<Unit>,
    },
    /// Input of the current epoch has moved the branch to this unit.
    Claimed { unit: Unit },
}

impl TablePartitions {
    /// How the branches of `node` are divided in its domain's `schedule`, while the domain is
    /// `running` or not.
    pub(super) fn of(schedule: &DomainSchedule, node: &ScheduledNode, running: bool) -> Self {
        let parametrization = node.resolved_parametrization.as_ref();
        let epochs = &schedule.partition_epochs;
        if let Some(parametrization) = parametrization
            && let Some(parametrizer) = parametrization.parametrizer()
            && let Some(epoch) = epochs.get(parametrizer)
            && let Some(transition) = &epoch.transition
            && node.keeps_state_per_key()
        {
            return Self::Moving {
                epoch: epoch.number,
                previous: transition.previous,
                current: epoch.partitions,
                running,
            };
        }
        Self::Settled(StatePartitioning::of(parametrization, epochs))
    }

    /// How the branches are divided once each is where it belongs. The place a read has come to is
    /// one among branches divided this way.
    pub(super) fn partitioning(self) -> StatePartitioning {
        match self {
            Self::Settled(partitioning) => partitioning,
            Self::Moving { epoch, current, .. } => StatePartitioning::Partitions {
                epoch,
                count: current,
            },
        }
    }

    /// Whether a branch can still be in another unit than the one it belongs to.
    pub(super) fn are_moving(self) -> bool {
        match self {
            Self::Settled(_) => false,
            Self::Moving { .. } => true,
        }
    }

    /// The lanes a read has left of a table whose entity is scheduled as `units`: every lane for a
    /// read that begins, and those from `position` on for one that continues. Nothing when the read
    /// has come to a lane the table does not have.
    ///
    /// A condition that selects one partition leaves out the others. That holds only while every
    /// branch is where it belongs, since the partition a row names is the one it was read from. A
    /// condition no row can meet leaves out every lane at any time.
    pub(super) fn unread(
        self,
        units: &BTreeSet<Unit>,
        partition: PartitionLookup,
        position: Option<&StateTablePosition>,
    ) -> Option<UnreadLanes> {
        if partition == PartitionLookup::Empty {
            return Some(UnreadLanes {
                lanes: Vec::new(),
                after: None,
            });
        }
        let resumed = position.map(|position| position.lane);
        let mut lanes = self.lanes(units, resumed);
        let mut after = None;
        if let Some(StateTablePosition { lane, reached }) = position {
            // The lanes are read in the order of what they are named by.
            let at = lanes.binary_search_by_key(lane, |lane| lane.id).ok()?;
            lanes.drain(..at);
            match reached {
                StateTableReach::End => {
                    lanes.remove(0);
                }
                StateTableReach::Branch(position) => after = Some(position.clone()),
            }
        }
        if !self.are_moving() {
            for lane in &mut lanes {
                lane.sources
                    .retain(|source| partition.matches_unit(source.unit));
            }
        }
        let next = lanes.first().map(|lane| lane.id);
        lanes.retain(|lane| !lane.sources.is_empty());
        if lanes.first().map(|lane| lane.id) != next {
            after = None;
        }
        Some(UnreadLanes { lanes, after })
    }

    /// Every lane of the table, in the order they are read. A read that `resumed` in the one lane
    /// of an inherited table keeps to that lane after the keys have settled.
    fn lanes(self, units: &BTreeSet<Unit>, resumed: Option<StateTableLane>) -> Vec<Lane> {
        match self {
            Self::Moving {
                previous,
                current,
                running,
                ..
            } if previous.is_inherited() || current.is_inherited() => {
                let copies: &[StateTableCopies] = if running {
                    &[StateTableCopies::AwaitingClaim, StateTableCopies::Claimed]
                } else {
                    &[StateTableCopies::Held]
                };
                vec![Lane::merged(units, copies)]
            }
            Self::Moving {
                previous, current, ..
            } => {
                let mut lanes = Vec::new();
                for target in current.units() {
                    lanes.push(Lane::of_partition(units, previous, current, target));
                }
                lanes
            }
            Self::Settled(_) if resumed == Some(StateTableLane::Merged) => {
                vec![Lane::merged(units, &[StateTableCopies::Held])]
            }
            Self::Settled(_) => {
                let mut lanes = Vec::new();
                for &unit in units {
                    lanes.push(Lane {
                        id: StateTableLane::Unit(unit),
                        sources: vec![LaneSource {
                            unit,
                            copies: StateTableCopies::Held,
                        }],
                    });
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
                epoch: None,
                belongs: None,
            },
            StateTableCopies::Held | StateTableCopies::AwaitingClaim => match partitions {
                TablePartitions::Settled(_) => CopyRank::Waiting {
                    epoch: origin.inherited.map(|placed| placed.epoch),
                    belongs: Some(self.unit),
                },
                TablePartitions::Moving { current, .. } => origin.waiting_in(self.unit, current),
            },
        }
    }
}

impl CopyOrigin {
    /// How much a copy in `unit` counts whose key goes where `current` places it.
    fn waiting_in(self, unit: Unit, current: ResolvedParametrizerPartitions) -> CopyRank {
        if !current.is_inherited() {
            // Where an external system placed the key before, and when, says nothing any more.
            let belongs = current.unit_of(self.seed) == unit;
            return CopyRank::Waiting {
                epoch: None,
                belongs: belongs.then_some(unit),
            };
        }
        let Some(placed) = self.inherited else {
            return CopyRank::Waiting {
                epoch: None,
                belongs: None,
            };
        };
        let belongs = current.unit_of(placed.partition.seed()) == unit;
        CopyRank::Waiting {
            epoch: Some(placed.epoch),
            belongs: belongs.then_some(unit),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU16;

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::{
        BranchKeyPosition, CreateRelay, CreateSchema, DomainName, ExternalPartition, FieldName,
        MaterializedRelayState, Model, NodeSchedule, ParametrizerName, ParametrizerPartitionEpoch,
        ParseAsType, RelayName, RelayParametrization, ResolvedParametrization, ScheduledDomain,
        SchemaField, SchemaFingerprint, SchemaName, StateTableBranchRows,
    };
    use nonzero_ext::nonzero;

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

    /// What a copy says whose key an external system placed in `partition` in `epoch`.
    fn placed(partition: u32, epoch: PartitionEpochNumber) -> CopyOrigin {
        CopyOrigin {
            seed: seed(1),
            inherited: Some(InheritedPartitionOrigin {
                partition: ExternalPartition::new(partition),
                epoch,
                unit: Unit::partition(partition),
            }),
        }
    }

    fn settled() -> TablePartitions {
        TablePartitions::Settled(StatePartitioning::Undivided)
    }

    /// Every branch is where `count` places it, in the parametrizer's epoch `epoch`.
    fn divided(
        epoch: PartitionEpochNumber,
        count: ResolvedParametrizerPartitions,
    ) -> TablePartitions {
        TablePartitions::Settled(StatePartitioning::Partitions { epoch, count })
    }

    fn moving(
        previous: ResolvedParametrizerPartitions,
        current: ResolvedParametrizerPartitions,
        running: bool,
    ) -> TablePartitions {
        TablePartitions::Moving {
            epoch: PartitionEpochNumber::FIRST.next(),
            previous,
            current,
            running,
        }
    }

    /// The lanes of a read that begins, without a condition.
    fn begun(table: TablePartitions, units: &BTreeSet<Unit>) -> Vec<Lane> {
        let UnreadLanes { lanes, after } = table
            .unread(units, PartitionLookup::All, None)
            .assured("a read that begins has every lane left");
        assert_eq!(after, None);
        lanes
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
        let lanes = begun(settled(), &partitions(12));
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
        let selected = |units: &BTreeSet<Unit>, partition| {
            settled()
                .unread(units, partition, None)
                .assured("a read that begins has every lane left")
                .lanes
        };
        assert_eq!(
            asked(&selected(&partitions(4), PartitionLookup::Only(2))),
            vec![(
                StateTableLane::Unit(Unit::partition(2)),
                vec![source(Unit::partition(2), StateTableCopies::Held)],
            )]
        );
        let single = BTreeSet::from([Unit::SINGLE]);
        assert!(selected(&single, PartitionLookup::Only(1)).is_empty());
    }

    #[test]
    fn a_condition_no_row_can_meet_leaves_no_lane_even_while_keys_move() {
        for table in [
            settled(),
            moving(direct(2), direct(4), true),
            moving(inherited(2), inherited(4), true),
        ] {
            let unread = table
                .unread(&partitions(4), PartitionLookup::Empty, None)
                .assured("a read that begins has every lane left");
            assert_eq!(
                unread,
                UnreadLanes {
                    lanes: Vec::new(),
                    after: None,
                }
            );
        }
    }

    /// A relay of the branches of `by_tenant`, as a schedule lists it.
    fn tenant_relay(
        partitions: ResolvedParametrizerPartitions,
        materialized_state: Option<MaterializedRelayState>,
    ) -> NodeSchedule {
        let tenant = SchemaField {
            name: FieldName::parse("tenant").assured("the test's names are valid"),
            ty: ParseAsType::String,
            optional: false,
            sensitive: false,
        };
        let key = CreateSchema {
            labels: Default::default(),
            name: SchemaName::parse("tenant_key").assured("the test's names are valid"),
            fields: vec![tenant],
        };
        let relay = CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: RelayName::parse("events").assured("the test's names are valid"),
            schema: SchemaName::parse("event").assured("the test's names are valid"),
            buffer: nonzero!(2usize),
            parametrization: RelayParametrization::parametrized_by(by_tenant()),
            materialized_state,
        };
        NodeSchedule::new(Model::Relay(relay), SchemaFingerprint::from_digest([1; 32]))
            .with_resolved_parametrization(Some(ResolvedParametrization::parametrized(
                by_tenant(),
                key,
                partitions,
            )))
    }

    fn by_tenant() -> ParametrizerName {
        ParametrizerName::parse("by_tenant").assured("the test's names are valid")
    }

    #[test]
    fn keys_move_while_the_parametrizer_of_what_keeps_them_is_in_transition() {
        let keeps_records = Some(MaterializedRelayState::LastByTimestamp);
        let of = |relay: &NodeSchedule, epoch: Option<&ParametrizerPartitionEpoch>, running| {
            let domain = DomainName::parse("default").assured("the test's names are valid");
            let epochs = epoch.map(|epoch| (by_tenant(), epoch.clone()));
            let scheduled = ScheduledDomain::new(domain, vec![relay.clone()], Vec::new())
                .with_partition_epochs(epochs.into_iter().collect());
            TablePartitions::of(&scheduled.schedule, &relay.node, running)
        };
        let records = tenant_relay(direct(4), keeps_records);
        let first = divided(PartitionEpochNumber::FIRST, direct(4));
        assert_eq!(of(&records, None, true), first);

        let changed = ParametrizerPartitionEpoch::changed(None, direct(2), direct(4));
        for running in [true, false] {
            assert_eq!(
                of(&records, Some(&changed), running),
                moving(direct(2), direct(4), running)
            );
        }
        let arrived = divided(changed.number, direct(4));
        // Nothing of a relay without records moves, and nothing moves once the count has retired.
        let passing = tenant_relay(direct(4), None);
        assert_eq!(of(&passing, Some(&changed), true), arrived);
        let retired = ParametrizerPartitionEpoch {
            transition: None,
            ..changed
        };
        assert_eq!(of(&records, Some(&retired), true), arrived);
        // A place among the branches stays one while they move there, and after that.
        let moving = moving(direct(2), direct(4), true);
        assert_eq!(moving.partitioning(), arrived.partitioning());
        assert_ne!(first.partitioning(), arrived.partitioning());
        // An entity no parametrizer divides is in no epoch of one.
        let whole = records
            .clone()
            .with_resolved_parametrization(Some(ResolvedParametrization::unparametrized()));
        assert_eq!(of(&whole, Some(&retired), true), settled());
    }

    #[test]
    fn a_continued_read_has_its_lane_and_those_after_it_left() {
        let units = partitions(12);
        let branch = StateTableBranchPosition {
            branch: Some(BranchKeyPosition::new(b"acme".to_vec())),
            rows: StateTableBranchRows::All,
        };
        let at = |reached| StateTablePosition {
            lane: StateTableLane::Unit(Unit::partition(9)),
            reached,
        };
        let unread = |partition, position: &StateTablePosition| {
            let UnreadLanes { lanes, after } = settled()
                .unread(&units, partition, Some(position))
                .assured("the table has the lane the read came to");
            let lanes: Vec<_> = lanes.into_iter().map(|lane| lane.id).collect();
            (lanes, after)
        };
        let lane = |index| StateTableLane::Unit(Unit::partition(index));

        let within = at(StateTableReach::Branch(branch.clone()));
        assert_eq!(
            unread(PartitionLookup::All, &within),
            (vec![lane(9), lane(10), lane(11)], Some(branch.clone()))
        );
        let past = at(StateTableReach::End);
        assert_eq!(
            unread(PartitionLookup::All, &past),
            (vec![lane(10), lane(11)], None)
        );
        // The lane a condition leaves out was read while its branches still moved.
        assert_eq!(
            unread(PartitionLookup::Only(11), &within),
            (vec![lane(11)], None)
        );
        assert_eq!(
            unread(PartitionLookup::Only(9), &within),
            (vec![lane(9)], Some(branch))
        );
        assert_eq!(unread(PartitionLookup::Only(3), &within), (vec![], None));
    }

    /// Every lane a read asks has a unit to ask, so an entity without units has nothing to read.
    #[test]
    fn a_table_that_no_unit_keeps_has_no_lane() {
        for partitions in [
            settled(),
            moving(inherited(2), inherited(4), true),
            moving(inherited(2), inherited(4), false),
        ] {
            assert_eq!(begun(partitions, &BTreeSet::new()), Vec::new());
        }
    }

    #[test]
    fn a_read_cannot_continue_in_a_lane_its_table_does_not_have() {
        for lane in [
            StateTableLane::Unit(Unit::SINGLE),
            StateTableLane::Unit(Unit::partition(4)),
        ] {
            let position = StateTablePosition {
                lane,
                reached: StateTableReach::End,
            };
            let unread = settled().unread(&partitions(4), PartitionLookup::All, Some(&position));
            assert_eq!(unread, None);
        }
        let position = StateTablePosition {
            lane: StateTableLane::Unit(Unit::partition(0)),
            reached: StateTableReach::End,
        };
        let moving = moving(inherited(2), inherited(4), true);
        let unread = moving.unread(&partitions(4), PartitionLookup::All, Some(&position));
        assert_eq!(unread, None);
    }

    #[test]
    fn a_moving_branch_is_looked_for_where_it_was_before_where_it_goes() {
        let grown = moving(direct(4), direct(8), true);
        let lanes = begun(grown, &partitions(8));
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
        let lanes = begun(shrunk, &partitions(8));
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
        let lanes = begun(shrunk, &partitions(4));
        let copies = StateTableCopies::PlacedIn(Unit::partition(1));
        assert_eq!(lanes[1].sources, vec![source(Unit::partition(1), copies)]);
    }

    #[test]
    fn the_first_partitions_take_their_keys_from_the_single_unit() {
        let mut units = partitions(3);
        units.insert(Unit::SINGLE);
        let lanes = begun(moving(direct(1), direct(3), true), &units);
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
        let lanes = begun(grown, &units);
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
        let lanes = begun(stopped, &units);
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
        let position = StateTablePosition {
            lane: StateTableLane::Merged,
            reached: StateTableReach::Branch(StateTableBranchPosition {
                branch: Some(BranchKeyPosition::new(b"acme".to_vec())),
                rows: StateTableBranchRows::All,
            }),
        };
        let unread = |partition| {
            settled()
                .unread(&partitions(3), partition, Some(&position))
                .assured("a read can end in the lane it began in")
        };
        let UnreadLanes { lanes, after } = unread(PartitionLookup::All);
        assert!(after.is_some());
        assert_eq!(lanes.len(), 1);
        assert_eq!(lanes[0].id, StateTableLane::Merged);
        assert_eq!(lanes[0].sources.len(), 3);
        // The branches have settled, so a condition on the partition leaves out the other units.
        let UnreadLanes { lanes, after } = unread(PartitionLookup::Only(1));
        assert!(after.is_some());
        assert_eq!(
            asked(&lanes),
            vec![(
                StateTableLane::Merged,
                vec![source(Unit::partition(1), StateTableCopies::Held)],
            )]
        );
    }

    #[test]
    fn the_copy_input_has_claimed_counts_before_any_other() {
        let grown = moving(direct(4), direct(8), true);
        let origin = CopyOrigin {
            seed: seed(13),
            inherited: None,
        };
        let copies = StateTableCopies::PlacedIn(Unit::partition(5));
        let before = source(Unit::partition(1), copies).rank(grown, origin);
        let claimed = source(Unit::partition(5), copies).rank(grown, origin);
        assert!(claimed > before);
    }

    #[test]
    fn the_later_unclaimed_copy_counts_and_then_the_one_where_it_belongs() {
        let grown = moving(inherited(2), inherited(4), true);
        let waiting = |unit, epoch, partition| {
            source(Unit::partition(unit), StateTableCopies::AwaitingClaim)
                .rank(grown, placed(partition, epoch))
        };
        let first = PartitionEpochNumber::FIRST;
        let second = first.next();
        assert!(waiting(0, second, 1) > waiting(1, first, 1));
        assert!(waiting(1, first, 1) > waiting(3, first, 1));
        // An external system sent the key to two of its partitions, and both copies are in place.
        assert!(waiting(3, first, 3) > waiting(1, first, 1));
        // Nothing says which of two copies counts that are equally old and both out of place.
        assert_eq!(waiting(0, first, 1), waiting(3, first, 1));
        let claimed =
            source(Unit::partition(0), StateTableCopies::Claimed).rank(grown, placed(1, first));
        assert!(claimed > waiting(1, second, 1));
    }

    #[test]
    fn the_copy_where_the_current_count_places_its_key_counts() {
        let own = CopyOrigin {
            seed: seed(1),
            inherited: None,
        };
        let external = placed(2, PartitionEpochNumber::FIRST.next());
        let held = |unit, partitions, origin| {
            source(Unit::partition(unit), StateTableCopies::Held).rank(partitions, origin)
        };
        // The parametrizer took the keys over from an external system. The domain stopped before
        // the unit that had the branch forgot it.
        let taken = moving(inherited(4), direct(2), false);
        assert!(held(1, taken, own) > held(2, taken, external));
        assert!(held(1, taken, own) > held(0, taken, external));
        // An external system took them over from the parametrizer.
        let given = moving(direct(2), inherited(4), false);
        assert!(held(2, given, external) > held(1, given, own));
        assert!(held(0, given, external) > held(1, given, own));
    }
}
