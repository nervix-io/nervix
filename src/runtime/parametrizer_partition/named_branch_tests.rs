//! What this node's own copy of a partition's table says about a branch, once the domain's plan has
//! left the node and while the partition count changes.
//!
//! Layer: test harness.
//! - **Owns.** Tests of the lookups that go by this node's own table alone: those of a stopping unit
//!   or route, which can ask no owner, and those of a unit whose partition count changes.
//! - **Depends on.** Installed partition services of a domain that has no execution on the node.
//! - **Must not know.** Which task looks a branch up, or what becomes of its records.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::ResolvedParametrizerPartitions;
use nonzero_ext::nonzero;

use super::{
    tests::{at, clock_at, subject, tenant},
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
        tenant_order(),
        1,
        clock_at(at(0)),
        ServiceOrigin {
            partitioning: two_partitions(),
            ..ServiceOrigin::on(runtime, &subject)
        },
    );
    runtime.install_partition_service(&service);
    let partition = TestBranchPartition { service };
    partition.replace(1, branches);
    partition
}

/// The lifetime whose batches a stopping unit still takes.
fn named_incarnation(
    runtime: &Runtime,
    key: &BranchKey,
) -> error_stack::Result<u64, BranchOwnershipError> {
    let subject = subject();
    runtime.named_branch_incarnation(&subject.domain, &subject.parametrizer, key)
}

/// The lifetime that counts new input of an ending route.
fn counting_incarnation(
    runtime: &Runtime,
    key: &BranchKey,
) -> error_stack::Result<u64, BranchOwnershipError> {
    let subject = subject();
    let hold = runtime.count_input_of_ending_route(&subject.domain, &subject.parametrizer, key)?;
    Ok(hold.branch().incarnation())
}

/// The lifetime of its own partition's branch that a unit finds while the partition count changes.
fn incarnation_in_transition(runtime: &Runtime, unit: Unit, key: &BranchKey) -> Option<u64> {
    let BranchPartitionSubject {
        domain,
        parametrizer,
        epoch,
        ..
    } = subject();
    let transition = UnitPartitionTransition {
        parametrizer,
        epoch,
        current: two_partitions(),
        previous: two_partitions(),
        holding: BTreeSet::new(),
        unit,
    };
    runtime
        .transition_branch_incarnation(&domain, &transition, key)
        .expect("this node has the partition's table")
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
        for lookup in [named_incarnation, counting_incarnation] {
            let found = lookup(&runtime, key).expect("its own partition names the branch");
            assert_eq!(found, incarnation);
        }
    }
}

/// A record runs only when its branch is named. A key its partition never held is left unnamed, and
/// a table the node never received names nothing.
#[test]
fn a_branch_its_partitions_table_does_not_name_is_refused() {
    let runtime = Runtime::default();
    let [known, unknown] = branches_of(Unit::partition(0));
    let [unread, _] = branches_of(Unit::partition(1));
    let refusals = |key: &BranchKey| {
        [named_incarnation, counting_incarnation]
            .map(|lookup| lookup(&runtime, key).expect_err("no table names the branch"))
    };
    for refusal in refusals(&unknown) {
        assert!(
            matches!(refusal.current_context(), BranchOwnershipError::Unavailable),
            "a node without the parametrizer's partitions knows none of its branches"
        );
    }

    install_partition(&runtime, Unit::partition(0), [(known, 3)]);
    for refusal in refusals(&unknown) {
        assert!(matches!(
            refusal.current_context(),
            BranchOwnershipError::Unnamed
        ));
    }
    for refusal in refusals(&unread) {
        assert!(
            matches!(refusal.current_context(), BranchOwnershipError::Unavailable),
            "the other partition's service is not installed, so nothing is known of its keys"
        );
    }
}

/// A branch that drains starts nothing new and still delivers what it has in motion. An ending
/// route therefore refuses new input for it, and a stopping unit takes what reaches it of the
/// branch.
#[test]
fn a_draining_branch_takes_what_it_has_in_motion_and_no_new_input() {
    let runtime = Runtime::default();
    let [draining, _] = branches_of(Unit::partition(0));
    let partition = install_partition(&runtime, Unit::partition(0), [(draining.clone(), 3)]);
    partition.publish(2, [(draining.clone(), 3, BranchDecisionKind::Drain)]);

    let taken = named_incarnation(&runtime, &draining).expect("the branch still delivers");
    assert_eq!(taken, 3);
    let refusal =
        counting_incarnation(&runtime, &draining).expect_err("new input needs a branch that lives");
    assert!(matches!(
        refusal.current_context(),
        BranchOwnershipError::Unnamed
    ));
}

/// While the partition count changes, a partition gives a branch to the one that claims its key. Its
/// table lists the branch until the claimant has it forget the key, but from the claim on the
/// branch is the claimant's. A branch that drains is still the partition's own until it is removed.
#[test]
fn a_branch_its_partition_gave_away_is_no_longer_one_of_its_own() {
    let runtime = Runtime::default();
    let unit = Unit::partition(0);
    let [given_away, draining] = branches_of(unit);
    let partition = install_partition(
        &runtime,
        unit,
        [(given_away.clone(), 3), (draining.clone(), 4)],
    );
    assert_eq!(
        incarnation_in_transition(&runtime, unit, &given_away),
        Some(3)
    );

    partition.publish(
        2,
        [
            (given_away.clone(), 3, BranchDecisionKind::Release),
            (draining.clone(), 4, BranchDecisionKind::Drain),
        ],
    );

    let refusal = named_incarnation(&runtime, &given_away)
        .expect_err("the branch belongs to the partition that claimed its key");
    assert!(matches!(
        refusal.current_context(),
        BranchOwnershipError::Unnamed
    ));
    assert_eq!(incarnation_in_transition(&runtime, unit, &given_away), None);
    assert_eq!(
        incarnation_in_transition(&runtime, unit, &draining),
        Some(4)
    );
}
