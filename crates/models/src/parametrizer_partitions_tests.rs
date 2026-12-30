//! Tests of the declaration kinds and of how a parametrizer's `MAX BRANCHES` is divided among its
//! partitions.
//!
//! Layer: test harness.
//!
//! - **Owns.** Coverage of what each declaration kind writes, and of the shares: exact totals, the
//!   order of the remainder, every partition count up to the total, a count above the total, units
//!   and the rendered groups; and of the units a key can move between when the count changes.
//! - **Depends on.** Partition declarations and their kinds, resolved partition layouts, execution
//!   units and the shares.
//! - **Must not know.** Where the shares are enforced, how a layout is resolved or who offers the
//!   kinds.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::BTreeSet,
    num::{NonZeroU16, NonZeroU64},
};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use strum::IntoEnumIterator as _;

use super::{
    BranchShareGroup, BranchShares, ParametrizerPartitionsKind, ResolvedParametrizerPartitions,
};
use crate::{PartitionSeed, Unit};

fn total(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).assured("the tests name positive totals")
}

fn count(value: u16) -> NonZeroU16 {
    NonZeroU16::new(value).assured("the tests name positive partition counts")
}

fn shares_of(shares: BranchShares, partitions: u16) -> Vec<u64> {
    let mut each = Vec::new();
    for index in 0..u32::from(partitions) {
        let share = shares
            .of_partition(index)
            .assured("every partition below the count holds a share");
        each.push(share.get());
    }
    each
}

#[test]
fn four_partitions_of_ten_branches_hold_three_three_two_and_two() {
    let shares = BranchShares::new(total(10), ResolvedParametrizerPartitions::Direct(count(4)));

    assert_eq!(shares_of(shares, 4), vec![3, 3, 2, 2]);
    assert_eq!(shares.of_partition(4), None);
    assert!(!shares.exceeds_total());
    assert_eq!(shares.effective_total(), total(10));
    assert_eq!(
        shares.groups(),
        vec![
            BranchShareGroup {
                share: total(3),
                first: 0,
                last: 1,
            },
            BranchShareGroup {
                share: total(2),
                first: 2,
                last: 3,
            },
        ]
    );
    assert_eq!(
        shares.to_string(),
        "3 in partitions 0-1, 2 in partitions 2-3"
    );
}

#[test]
fn every_partition_count_up_to_the_total_divides_it_exactly_with_the_remainder_first() {
    for declared in 1..=64_u16 {
        for partitions in 1..=declared {
            let shares = BranchShares::new(
                total(u64::from(declared)),
                ResolvedParametrizerPartitions::Direct(count(partitions)),
            );
            let each = shares_of(shares, partitions);
            let mut sum = 0_u64;
            for share in &each {
                sum = sum
                    .checked_add(*share)
                    .assured("shares of a total up to 64 add up within u64");
            }
            assert_eq!(sum, u64::from(declared), "{declared} over {partitions}");
            let smallest = each
                .last()
                .copied()
                .assured("a layout has at least one partition");
            let larger = u64::from(declared) % u64::from(partitions);
            for (index, share) in (0_u64..).zip(&each) {
                let expected = if index < larger {
                    smallest
                        .checked_add(1)
                        .assured("the larger shares exceed the smallest by one")
                } else {
                    smallest
                };
                assert_eq!(
                    *share, expected,
                    "partition {index} of {declared} over {partitions}"
                );
            }
            assert!(!shares.exceeds_total());
            assert_eq!(shares.effective_total(), total(u64::from(declared)));

            let mut next = 0_u32;
            for group in shares.groups() {
                assert_eq!(group.first, next, "{declared} over {partitions}");
                for index in group.first..=group.last {
                    assert_eq!(shares.of_partition(index), Some(group.share));
                }
                next = group
                    .last
                    .checked_add(1)
                    .assured("a group ends below the 16-bit partition count");
            }
            assert_eq!(next, u32::from(partitions), "{declared} over {partitions}");
        }
    }
}

#[test]
fn a_layout_with_more_partitions_than_the_total_gives_every_partition_one_branch() {
    let shares = BranchShares::new(
        total(2),
        ResolvedParametrizerPartitions::Inherited(count(4)),
    );

    assert_eq!(shares_of(shares, 4), vec![1, 1, 1, 1]);
    assert!(shares.exceeds_total());
    assert_eq!(shares.effective_total(), total(4));
    assert_eq!(
        shares.groups(),
        vec![BranchShareGroup {
            share: NonZeroU64::MIN,
            first: 0,
            last: 3,
        }]
    );
    assert_eq!(shares.to_string(), "1 in partitions 0-3");
}

#[test]
fn units_hold_the_share_of_the_partition_their_layout_schedules_them_for() {
    let whole = BranchShares::new(total(100), ResolvedParametrizerPartitions::ONE);
    assert_eq!(whole.of_unit(Unit::SINGLE), Some(total(100)));
    assert_eq!(whole.of_unit(Unit::partition(0)), None);
    assert_eq!(whole.to_string(), "100 in partition 0");

    let pair = BranchShares::new(total(5), ResolvedParametrizerPartitions::Direct(count(2)));
    assert_eq!(pair.of_unit(Unit::partition(0)), Some(total(3)));
    assert_eq!(pair.of_unit(Unit::partition(1)), Some(total(2)));
    assert_eq!(pair.of_unit(Unit::partition(2)), None);
    assert_eq!(pair.of_unit(Unit::SINGLE), None);
    assert_eq!(pair.of_unit(Unit::FIRST_INSTANCE), None);
    assert_eq!(pair.to_string(), "3 in partition 0, 2 in partition 1");

    let single_inherited = BranchShares::new(
        total(7),
        ResolvedParametrizerPartitions::Inherited(count(1)),
    );
    assert_eq!(single_inherited.of_unit(Unit::SINGLE), Some(total(7)));
}

/// What the partitions `instance` serves hold, added up one by one.
fn served_one_by_one(shares: BranchShares, instance: u64, instances: NonZeroU64) -> u64 {
    let mut branches = 0;
    for unit in shares.partitions().units_served_by(instance, instances) {
        let share = shares
            .of_unit(unit)
            .assured("a layout holds a share for each unit it deals out");
        branches += share.get();
    }
    branches
}

/// An instance serves the branches of the partitions that are dealt to it, for even and uneven
/// shares, for more instances than partitions and for more partitions than branches.
#[test]
fn an_emitter_instance_serves_the_shares_of_the_partitions_dealt_to_it() {
    for declared in [1, 2, 7, 10, 16, 33] {
        for partitions in 1..=20 {
            let layout = ResolvedParametrizerPartitions::Inherited(count(partitions));
            let shares = BranchShares::new(total(declared), layout);
            for instances in 1..=24 {
                let instances = total(instances);
                let mut together = 0;
                for instance in 0..instances.get() {
                    let served = shares.of_instance(instance, instances);
                    assert_eq!(
                        served,
                        served_one_by_one(shares, instance, instances),
                        "{declared} branches, {partitions} partitions, instance {instance} of \
                         {instances}"
                    );
                    let dealt = layout.units_served_by(instance, instances).len();
                    assert_eq!(
                        shares.partitions_of_instance(instance, instances),
                        u64::try_from(dealt).assured("a layout has fewer partitions than 2^64"),
                        "{partitions} partitions, instance {instance} of {instances}"
                    );
                    together += served;
                }
                assert_eq!(together, shares.effective_total().get());
            }
        }
    }
}

/// Five partitions of seven branches hold 2, 2, 1, 1 and 1. Of two instances, one serves
/// partitions 0, 2 and 4 and the other partitions 1 and 3. A sixth instance serves nothing.
#[test]
fn an_instance_no_partition_is_dealt_to_serves_no_branch() {
    let layout = ResolvedParametrizerPartitions::Direct(count(5));
    let shares = BranchShares::new(total(7), layout);
    let served = |instance, instances| {
        let instances = total(instances);
        (
            shares.partitions_of_instance(instance, instances),
            shares.of_instance(instance, instances),
        )
    };
    assert_eq!(served(0, 2), (3, 4));
    assert_eq!(served(1, 2), (2, 3));
    assert_eq!(served(4, 6), (1, 1));
    assert_eq!(served(5, 6), (0, 0));
    assert_eq!(served(6, 6), (0, 0));
}

#[test]
fn one_instance_serves_the_largest_total_without_overflow() {
    for partitions in [1, 2, u16::MAX] {
        let layout = ResolvedParametrizerPartitions::Direct(count(partitions));
        let shares = BranchShares::new(NonZeroU64::MAX, layout);
        assert_eq!(shares.of_instance(0, NonZeroU64::MIN), u64::MAX);
        assert_eq!(shares.of_instance(u64::MAX, NonZeroU64::MAX), 0);
    }
}

#[test]
fn the_largest_total_over_the_largest_count_divides_without_overflow() {
    let shares = BranchShares::new(
        NonZeroU64::MAX,
        ResolvedParametrizerPartitions::Direct(NonZeroU16::MAX),
    );
    let mut sum = 0_u128;
    for share in shares_of(shares, u16::MAX) {
        sum = sum
            .checked_add(u128::from(share))
            .assured("65535 shares of at most u64::MAX add up within u128");
    }
    assert_eq!(sum, u128::from(u64::MAX));
    assert_eq!(shares.effective_total(), NonZeroU64::MAX);
}

#[test]
fn each_declaration_kind_writes_the_count_and_text_of_its_declaration() {
    let kinds: Vec<ParametrizerPartitionsKind> = ParametrizerPartitionsKind::iter().collect();
    assert_eq!(
        kinds,
        [
            ParametrizerPartitionsKind::Direct,
            ParametrizerPartitionsKind::Inherited,
            ParametrizerPartitionsKind::InheritedGrouped,
        ],
        "the kinds follow the order of the declarations"
    );
    for kind in kinds {
        let declaration = kind
            .declare(|| "4".parse::<NonZeroU16>().map_err(Report::new))
            .assured("4 is a valid partition count");
        assert_eq!(ParametrizerPartitionsKind::from(declaration), kind);
        assert_eq!(
            kind.writes_count(),
            declaration.declared_count().is_some(),
            "{kind:?} writes a count exactly when its declaration declares one"
        );
        assert_eq!(
            kind.choice().replace("<count>", "4"),
            declaration.to_string(),
            "{kind:?} is spelled as its declaration is written"
        );
        let refused = kind.declare(|| "four".parse::<NonZeroU16>().map_err(Report::new));
        assert_eq!(
            refused.is_err(),
            kind.writes_count(),
            "{kind:?} reads a count only when it writes one"
        );
    }
}

#[test]
fn a_key_moves_between_two_units_exactly_when_one_seed_belongs_to_both() {
    for previous in 1..=12_u16 {
        for next in 1..=12_u16 {
            let before = ResolvedParametrizerPartitions::Direct(count(previous));
            let after = ResolvedParametrizerPartitions::Direct(count(next));
            // The remainders of a seed repeat after the product of the two counts at the latest.
            let mut moves = BTreeSet::new();
            for number in 0..u64::from(previous) * u64::from(next) {
                let seed = PartitionSeed::from_le_bytes(number.to_le_bytes());
                moves.insert((before.unit_of(seed), after.unit_of(seed)));
            }
            for unit in before.units() {
                for target in after.units() {
                    assert_eq!(
                        before.may_move(unit, after, target),
                        moves.contains(&(unit, target)),
                        "from {unit:?} of {previous} to {target:?} of {next}",
                    );
                }
            }
        }
    }
}
