//! What this node's own copy of a partition's table says about a branch once the domain's plan has
//! left the node.
//!
//! Layer: test harness.
//! - **Owns.** Tests of the lookup a stopping unit or route uses when it can ask no owner.
//! - **Depends on.** Installed partition services of a domain that has no execution on the node.
//! - **Must not know.** Which task looks a branch up, or what becomes of its records.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::ResolvedParametrizerPartitions;
use nonzero_ext::nonzero;

use super::{
    tests::{subject, tenant},
    *,
};

/// The layout of a parametrizer that divides its keys among two partitions.
fn two_partitions() -> RelayPartitioning {
    RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(nonzero!(2u16)))
}

/// Two branches whose keys `unit` holds under [`two_partitions`].
fn branches_of(unit: Unit) -> [BranchKey; 2] {
    let mut held = (0..64)
        .map(|index| tenant(&format!("tenant-{index}")))
        .filter(|key| {
            two_partitions()
                .unit_of(&Some(key.clone()))
                .is_ok_and(|holder| holder == unit)
        });
    let mut next = || held.next().expect("64 keys put several in each partition");
    [next(), next()]
}

/// Installs partition `unit` of the test parametrizer, divided in two, the way a node that follows
/// its owner holds it, with a complete table that names `branches`.
fn install_partition(
    runtime: &Runtime,
    unit: Unit,
    branches: impl IntoIterator<Item = (BranchKey, u64)>,
) -> TestBranchPartition {
    let subject = BranchPartitionSubject { unit, ..subject() };
    let service = ParametrizerPartitionService::new(
        subject.clone(),
        None,
        ClusterNodeName::parse("node-1").expect("valid owner"),
        two_partitions(),
        tenant_order(),
        1,
        OwnershipHandoffFreezeState::of_unit(runtime, partition_key(&subject)),
        None,
        runtime.parametrizer_branch_changes(&subject.domain, &subject.parametrizer),
    );
    runtime
        .inner
        .parametrizer_partitions
        .insert(partition_key(&subject), service.clone());
    let partition = TestBranchPartition { service };
    partition.replace(1, branches);
    partition
}

fn named_incarnation(
    runtime: &Runtime,
    key: &BranchKey,
) -> error_stack::Result<u64, BranchOwnershipError> {
    let subject = subject();
    runtime.named_branch_incarnation(&subject.domain, &subject.parametrizer, key)
}

/// The domain's plan divides keys among the partitions, and a teardown removes it before it ends
/// the domain's tasks. The partitions the node still holds were installed with the same layout, so
/// each branch is found in the table of its own partition.
#[test]
fn a_branch_is_found_in_its_own_partition_after_the_domains_plan_left() {
    let runtime = Runtime::default();
    let [first, _] = branches_of(Unit::partition(0));
    let [second, _] = branches_of(Unit::partition(1));
    install_partition(&runtime, Unit::partition(0), [(first.clone(), 3)]);
    install_partition(&runtime, Unit::partition(1), [(second.clone(), 8)]);

    for (key, incarnation) in [(&first, 3), (&second, 8)] {
        assert!(
            !runtime.can_ask_partition_owner(&subject().domain, &subject().parametrizer, key),
            "without the domain's plan the node knows no owner to ask"
        );
        let named = named_incarnation(&runtime, key).expect("its own partition names the branch");
        assert_eq!(named, incarnation);
    }
}

/// A record runs only when its branch is named. A key its partition never held and a branch its
/// partition is ending are both left unnamed, and a table the node never received names nothing.
#[test]
fn a_branch_its_partitions_table_does_not_name_is_refused() {
    let runtime = Runtime::default();
    let [ending, unknown] = branches_of(Unit::partition(0));
    let [unread, _] = branches_of(Unit::partition(1));
    let refusal = |key: &BranchKey| {
        named_incarnation(&runtime, key).expect_err("no table names the branch as living")
    };
    assert!(
        matches!(
            refusal(&unknown).current_context(),
            BranchOwnershipError::Unavailable
        ),
        "a node without the parametrizer's partitions knows none of its branches"
    );

    let first = install_partition(&runtime, Unit::partition(0), [(ending.clone(), 3)]);
    first.publish(2, [(ending.clone(), 3, BranchDecisionKind::Drain)]);
    for key in [&unknown, &ending] {
        assert!(matches!(
            refusal(key).current_context(),
            BranchOwnershipError::Unnamed
        ));
    }
    assert!(
        matches!(
            refusal(&unread).current_context(),
            BranchOwnershipError::Unavailable
        ),
        "the other partition's service is not installed, so nothing is known of its keys"
    );
}
