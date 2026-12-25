//! What a node's views together say about a branch that can move.
//!
//! Layer: test harness.
//! - **Owns.** When a branch counts as held, as removed and as unknown while the partition count
//!   changes.
//! - **Depends on.** The look across the views, over services a test installs.
//! - **Must not know.** How a view gets its table, or what a unit does with the answer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::{
    super::tests::{subject, tenant},
    *,
};

/// While the partition count changes, a key's branch counts as held while any published view
/// of the current or the previous count holds it, as removed once every such view is known and
/// none does, and as unknown while one of those views is missing.
#[test]
fn a_moving_key_is_held_while_any_view_of_either_partition_count_holds_it() {
    let runtime = Runtime::default();
    let subject = subject();
    let owner = ClusterNodeName::parse("node-1").expect("valid owner");
    let partitioning = |count| {
        RelayPartitioning::of_partitions(nervix_models::ResolvedParametrizerPartitions::Direct(
            std::num::NonZeroU16::new(count).expect("a positive partition count"),
        ))
    };
    // Growing from two partitions to three: the views of units 0, 1 and 2 decide.
    let transition = UnitPartitionTransition {
        parametrizer: subject.parametrizer.clone(),
        epoch: subject.epoch,
        current: partitioning(3),
        previous: partitioning(2),
        unit: Unit::partition(2),
    };
    let holds = |key: &BranchKey| {
        runtime.branch_partition_views_hold_key(
            &subject.domain,
            &subject.parametrizer,
            &transition,
            key,
        )
    };
    let holds_incarnation = |key: &BranchKey, incarnation| {
        runtime.branch_partition_views_hold_incarnation(
            &subject.domain,
            &subject.parametrizer,
            &transition,
            key,
            incarnation,
        )
    };
    let install = |unit, branches: Vec<(BranchKey, u64)>| {
        runtime.install_test_branch_partition(
            &subject.domain,
            &subject.parametrizer,
            unit,
            owner.clone(),
            branches,
        )
    };
    let first = install(Unit::partition(0), vec![(tenant("acme"), 1)]);
    let _second = install(Unit::partition(1), vec![(tenant("beta"), 2)]);
    assert_eq!(
        holds(&tenant("acme")),
        Some(true),
        "one view holding the key is enough"
    );
    assert_eq!(
        holds(&tenant("gamma")),
        None,
        "while a view is missing, a key no known view holds may still be held"
    );

    let _third = install(Unit::partition(2), Vec::new());
    assert_eq!(holds(&tenant("gamma")), Some(false));
    first.publish(2, [(tenant("acme"), 1, BranchDecisionKind::Remove)]);
    assert_eq!(
        holds(&tenant("acme")),
        Some(false),
        "a removed key is held by no view of either count"
    );
    assert_eq!(holds_incarnation(&tenant("beta"), 2), Some(true));
    assert_eq!(
        holds_incarnation(&tenant("beta"), 1),
        Some(false),
        "a view holding another incarnation does not hold this one"
    );
}
