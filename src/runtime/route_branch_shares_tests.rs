//! Owner tests of a route's count of its branches by partition: a partition is over its share only
//! by its own branches, counting a branch reports its own partition's excess, every way a route
//! gains or loses a branch moves the count, and a route without a limit or a key without a
//! partition counts nothing.

use std::num::{NonZeroU16, NonZeroU64, NonZeroUsize};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    ExternalPartition, FieldName, InheritedPartitionOrigin, PartitionEpochNumber,
    ResolvedParametrizerPartitions, Unit,
};

use super::{PartitionExcess, RouteBranchLimit, RouteBranchShares};
use crate::{
    runtime::branch_key::{BranchKey, RelayPartitioning},
    runtime_schema::RuntimeValue,
};

fn tenant(name: &str) -> Option<BranchKey> {
    let field = FieldName::try_from("tenant".to_owned())
        .assured("a test field name satisfies the field grammar");
    Some(
        BranchKey::from_fields([(field, RuntimeValue::String(name.to_owned()))])
            .assured("a test key is well formed"),
    )
}

fn inherited(name: &str, partition: u32) -> Option<BranchKey> {
    let field = FieldName::try_from("tenant".to_owned())
        .assured("a test field name satisfies the field grammar");
    let origin = InheritedPartitionOrigin {
        partition: ExternalPartition::new(partition),
        epoch: PartitionEpochNumber::FIRST,
        unit: Unit::SINGLE,
    };
    Some(
        BranchKey::from_inherited_fields([(field, RuntimeValue::String(name.to_owned()))], origin)
            .assured("a test inherited key is well formed"),
    )
}

fn direct(partitions: u16) -> RelayPartitioning {
    RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(
        NonZeroU16::new(partitions).assured("the tests name positive partition counts"),
    ))
}

fn limit(max_branches: u64, partitioning: RelayPartitioning) -> RouteBranchShares {
    RouteBranchShares::new(Some(RouteBranchLimit::new(
        NonZeroU64::new(max_branches).assured("the tests name positive maxima"),
        partitioning,
    )))
}

fn excess(partition: Unit, excess: usize) -> PartitionExcess {
    PartitionExcess {
        partition,
        excess: NonZeroUsize::new(excess).assured("the tests name positive excesses"),
    }
}

/// Under two partitions eta and theta land in partition 0, and acme and beta in partition 1, as
/// `relay_partitions.feature` documents.
#[test]
fn the_documented_keys_land_in_the_partitions_the_tests_count_them_in() {
    let partitioning = direct(2);
    for (name, partition) in [("eta", 0), ("theta", 0), ("acme", 1), ("beta", 1)] {
        assert_eq!(
            partitioning
                .unit_of(&tenant(name))
                .assured("a concrete key of a direct layout has a partition"),
            Unit::partition(partition),
            "{name}"
        );
    }
}

#[test]
fn a_new_key_puts_only_its_own_partition_over_its_share() {
    let mut shares = limit(2, direct(2));
    assert_eq!(shares.hold(&tenant("acme")), None);
    assert_eq!(shares.hold(&tenant("eta")), None);
    assert!(shares.excesses().is_empty());

    // theta joins eta in partition 0, whose share is 1; acme's partition 1 stays within its share.
    assert_eq!(
        shares.hold(&tenant("theta")),
        Some(excess(Unit::partition(0), 1))
    );
    assert_eq!(shares.excesses(), vec![excess(Unit::partition(0), 1)]);
    assert!(
        shares
            .members_of(Unit::partition(0))
            .contains(&tenant("eta"))
    );
    assert!(
        !shares
            .members_of(Unit::partition(0))
            .contains(&tenant("acme"))
    );

    shares.release(&tenant("eta"));
    assert!(shares.excesses().is_empty());
    assert_eq!(shares.held_in(Unit::partition(0)), 1);
    assert_eq!(shares.held_in(Unit::partition(1)), 1);
}

#[test]
fn an_uneven_division_gives_the_first_partition_the_larger_share() {
    let mut shares = limit(3, direct(2));
    for name in ["eta", "theta", "acme"] {
        assert_eq!(shares.hold(&tenant(name)), None, "{name}");
    }
    assert!(shares.excesses().is_empty());

    assert_eq!(
        shares.hold(&tenant("beta")),
        Some(excess(Unit::partition(1), 1))
    );
    assert_eq!(shares.excesses(), vec![excess(Unit::partition(1), 1)]);
}

#[test]
fn a_whole_layout_counts_every_key_against_the_whole_maximum() {
    let mut shares = limit(2, RelayPartitioning::Whole);
    assert_eq!(shares.hold(&tenant("eta")), None);
    assert_eq!(shares.hold(&tenant("theta")), None);
    assert_eq!(shares.hold(&tenant("acme")), Some(excess(Unit::SINGLE, 1)));
    assert!(shares.members_of(Unit::SINGLE).contains(&tenant("eta")));
    assert!(
        !shares
            .members_of(Unit::partition(0))
            .contains(&tenant("eta"))
    );
    assert_eq!(shares.held_in(Unit::SINGLE), 3);
    assert_eq!(shares.held_in(Unit::partition(0)), 0);

    shares.release(&tenant("theta"));
    assert!(shares.excesses().is_empty());

    shares.release_all();
    assert!(shares.excesses().is_empty());
    assert_eq!(shares.held_in(Unit::SINGLE), 0);
}

#[test]
fn an_observed_count_above_the_maximum_gives_every_partition_one_branch() {
    let mut shares = limit(
        2,
        RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Inherited(
            NonZeroU16::new(4).assured("four partitions are a positive count"),
        )),
    );
    for (name, partition) in [("alpha", 0), ("beta", 1), ("gamma", 2), ("delta", 3)] {
        shares.hold(&inherited(name, partition));
    }
    assert!(shares.excesses().is_empty());

    assert_eq!(
        shares.hold(&inherited("epsilon", 0)),
        Some(excess(Unit::partition(0), 1))
    );
    assert_eq!(shares.excesses(), vec![excess(Unit::partition(0), 1)]);

    // The same key admitted from another origin moves to the partition that origin names, and
    // reports that partition's excess.
    assert_eq!(
        shares.rekey(&inherited("epsilon", 0), &inherited("epsilon", 1)),
        Some(excess(Unit::partition(1), 1))
    );
    assert_eq!(shares.excesses(), vec![excess(Unit::partition(1), 1)]);
    assert_eq!(shares.held_in(Unit::partition(0)), 1);

    // A move into a partition with room reports no excess: gamma's release leaves room in
    // partition 2.
    shares.release(&inherited("gamma", 2));
    assert_eq!(
        shares.rekey(&inherited("epsilon", 1), &inherited("epsilon", 2)),
        None
    );
    assert!(shares.excesses().is_empty());
    assert_eq!(shares.held_in(Unit::partition(2)), 1);
}

#[test]
fn every_partition_over_its_share_is_listed_in_partition_order() {
    let mut shares = limit(
        4,
        RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Inherited(
            NonZeroU16::new(4).assured("four partitions are a positive count"),
        )),
    );
    for (name, partition) in [
        ("gamma", 3),
        ("alpha", 1),
        ("delta", 3),
        ("beta", 1),
        ("epsilon", 3),
    ] {
        shares.hold(&inherited(name, partition));
    }
    assert_eq!(
        shares.excesses(),
        vec![excess(Unit::partition(1), 1), excess(Unit::partition(3), 2)]
    );
    assert_eq!(shares.held_in(Unit::partition(0)), 0);
    assert_eq!(shares.held_in(Unit::partition(3)), 3);

    shares.release_all();
    assert!(shares.excesses().is_empty());
    assert_eq!(shares.held_in(Unit::partition(3)), 0);
}

#[test]
fn an_inherited_layout_of_one_partition_counts_only_keys_with_an_external_partition() {
    let mut shares = limit(
        1,
        RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Inherited(
            NonZeroU16::MIN,
        )),
    );
    assert_eq!(shares.hold(&inherited("alpha", 0)), None);
    // Every external partition lies in the layout's one Single unit.
    assert_eq!(
        shares.hold(&inherited("beta", 5)),
        Some(excess(Unit::SINGLE, 1))
    );
    assert!(
        shares
            .members_of(Unit::SINGLE)
            .contains(&inherited("alpha", 0))
    );

    // A key without the external coordinate the layout reads has no partition to count in.
    assert_eq!(shares.hold(&tenant("gamma")), None);
    assert!(!shares.members_of(Unit::SINGLE).contains(&tenant("gamma")));
    assert_eq!(shares.held_in(Unit::SINGLE), 2);

    shares.release(&inherited("beta", 5));
    assert!(shares.excesses().is_empty());
}

#[test]
fn a_route_without_a_limit_and_a_key_without_a_partition_count_nothing() {
    let mut unlimited = RouteBranchShares::new(None);
    assert_eq!(unlimited.hold(&tenant("eta")), None);
    assert!(!unlimited.members_of(Unit::SINGLE).contains(&tenant("eta")));
    assert_eq!(unlimited.held_in(Unit::SINGLE), 0);

    let mut shares = limit(1, direct(2));
    assert_eq!(shares.hold(&None), None);
    shares.release(&None);
    assert!(shares.excesses().is_empty());
    assert!(!shares.members_of(Unit::partition(0)).contains(&None));

    // A key the route never counted leaves no count behind and takes none from another key.
    shares.hold(&tenant("acme"));
    shares.release(&tenant("eta"));
    assert_eq!(shares.held_in(Unit::partition(0)), 0);
    assert_eq!(shares.held_in(Unit::partition(1)), 1);
}

#[test]
fn a_layout_awaiting_its_topology_or_a_unit_no_count_schedules_holds_no_share() {
    let maximum = NonZeroU64::new(4).assured("a positive test maximum");
    // While an inherited topology is awaited no key has a partition, so the route counts nothing.
    let awaiting = RelayPartitioning::of_layout(None);
    assert_eq!(awaiting, RelayPartitioning::AwaitingTopology);
    assert_eq!(awaiting.branch_share(maximum, Unit::SINGLE), None);
    let mut shares = RouteBranchShares::new(Some(RouteBranchLimit::new(maximum, awaiting)));
    assert_eq!(shares.hold(&tenant("eta")), None);
    assert!(shares.excesses().is_empty());
    assert!(!shares.members_of(Unit::SINGLE).contains(&tenant("eta")));

    // A unit neither the current nor a previous count schedules holds no share.
    assert_eq!(
        direct(2).unit_branch_share(None, maximum, Unit::partition(3)),
        None
    );
    assert_eq!(
        direct(4).unit_branch_share(Some(direct(2)), maximum, Unit::partition(3)),
        NonZeroUsize::new(1)
    );
    assert_eq!(
        direct(2).unit_branch_share(Some(direct(4)), maximum, Unit::partition(3)),
        NonZeroUsize::new(1)
    );
}
