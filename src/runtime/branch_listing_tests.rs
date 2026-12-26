//! What the lists a node knows say about the branches a unit restored, and from when on.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of the word a list gives about one lifetime of a key, before and after the
//!   list's owner confirmed it or a complete list arrived, and of which list a unit goes by while
//!   its partition count changes.
//! - **Depends on.** The lookup in a node's lists by the plan of its domain, and a partition's owner
//!   on another node that answers only when a test has it do so.
//! - **Must not know.** What a unit does with a branch no list names, or how an owner finds out
//!   what a node missed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use futures_util::FutureExt as _;
use nervix_interconnect::BranchDecisionKind;
use nervix_primitives::time::timeout;

use super::*;
use crate::runtime::{
    parametrizer_partition::transition_tests::{changed_epoch, direct, scheduled},
    test_fixtures::{
        SilentOwner, domain, install_test_domain_revision, install_unpaced_test_domain, named,
        schedule_parametrizer, string_branch_key,
    },
};

/// The lifetime of `acme` that the list names.
const PRESENT: u64 = 7;
/// An earlier lifetime of `acme`, which ended.
const FORMER: u64 = 3;

/// A node, and the parametrizer whose one partition lists the branches of its unit by the plan of
/// the domain.
struct Node {
    runtime: Runtime,
    domain: DomainName,
    parametrizer: ParametrizerName,
}

impl Node {
    fn new() -> Self {
        let node = Self {
            runtime: Runtime::default(),
            domain: domain("default"),
            parametrizer: named("by_tenant"),
        };
        install_unpaced_test_domain(&node.runtime, &node.domain);
        schedule_parametrizer(&node.runtime, &node.domain);
        node
    }

    fn ask(&self) -> ListConfirmation {
        ListConfirmation::ask(
            &self.runtime,
            &self.domain,
            &self.parametrizer,
            Unit::SINGLE,
            None,
        )
    }

    /// What the node's list says about the lifetime `incarnation` of tenant `name`.
    fn says(
        &self,
        confirmation: &ListConfirmation,
        name: &str,
        incarnation: u64,
    ) -> ListedLifetime {
        let key = string_branch_key("tenant", name);
        self.lists(confirmation).find(&key, incarnation)
    }

    fn lists(&self, confirmation: &ListConfirmation) -> UnitBranchLists<'_> {
        UnitBranchLists::new(
            &self.runtime,
            &self.domain,
            &self.parametrizer,
            None,
            confirmation,
        )
    }
}

/// A list that names a branch can be as outdated as one that does not: the branch may have ended
/// while the node was out of reach. So before the owner confirmed the list it says neither.
#[nervix_primitives::test]
async fn a_list_says_nothing_about_a_branch_before_its_owner_confirmed_it() {
    let node = Node::new();
    let mut owner = SilentOwner::beside(&node.runtime).await;
    let acme = string_branch_key("tenant", "acme").assured("one field forms a branch key");
    let _partition = node.runtime.install_test_branch_partition(
        &node.domain,
        &node.parametrizer,
        Unit::SINGLE,
        owner.node.clone(),
        [(acme, PRESENT)],
    );

    let mut confirmation = node.ask();
    owner.until_asked_about_its_table().await;
    assert!(!confirmation.own_list_decides());
    for (name, incarnation) in [("acme", PRESENT), ("acme", FORMER), ("beta", PRESENT)] {
        assert_eq!(
            node.says(&confirmation, name, incarnation),
            ListedLifetime::Unknown
        );
    }
    assert_eq!(
        node.lists(&confirmation).find(&None, PRESENT),
        ListedLifetime::Named,
        "nothing lists the one branch of unparametrized work, and nothing removes it"
    );

    owner.confirm_table();
    timeout(Duration::from_secs(30), confirmation.progressed())
        .await
        .assured("the owner confirms its table");
    assert!(confirmation.is_settled());
    assert_eq!(
        node.says(&confirmation, "acme", PRESENT),
        ListedLifetime::Named
    );
    assert_eq!(
        node.says(&confirmation, "acme", FORMER),
        ListedLifetime::Unnamed
    );
    assert_eq!(
        node.says(&confirmation, "beta", PRESENT),
        ListedLifetime::Unnamed
    );
}

/// A branch that drains is on its partition's list for as long as it still delivers something, so
/// what it continued with is its own to pass on. Only its removal ends it.
#[nervix_primitives::test]
async fn a_list_names_a_branch_until_its_partition_removes_it() {
    let node = Node::new();
    let acme = string_branch_key("tenant", "acme").assured("one field forms a branch key");
    let partition = node.runtime.install_test_branch_partition(
        &node.domain,
        &node.parametrizer,
        Unit::SINGLE,
        named("node-1"),
        [(acme.clone(), PRESENT)],
    );
    let confirmation = ListConfirmation::without_restored_branches();
    let says = |incarnation| node.says(&confirmation, "acme", incarnation);
    assert_eq!(says(PRESENT), ListedLifetime::Named);
    assert_eq!(says(FORMER), ListedLifetime::Unnamed);

    partition.publish(2, [(acme.clone(), PRESENT, BranchDecisionKind::Drain)]);
    assert_eq!(says(PRESENT), ListedLifetime::Named);

    partition.publish(3, [(acme, PRESENT, BranchDecisionKind::Remove)]);
    assert_eq!(says(PRESENT), ListedLifetime::Unnamed);
}

/// The node that decides about a list has missed none of its own decisions, so its units ask nobody
/// and go by the list at once.
#[nervix_primitives::test]
async fn a_list_the_node_decides_itself_needs_no_confirmation() {
    let node = Node::new();
    let partition = node.runtime.install_test_owned_branch_partition(
        &node.domain,
        &node.parametrizer,
        Unit::SINGLE,
        named("node-1"),
    );
    let acme = string_branch_key("tenant", "acme").assured("one field forms a branch key");
    partition.replace(1, [(acme, PRESENT)]);

    let confirmation = node.ask();
    assert!(confirmation.is_settled());
    assert_eq!(
        node.says(&confirmation, "acme", PRESENT),
        ListedLifetime::Named
    );
    assert_eq!(
        node.says(&confirmation, "beta", PRESENT),
        ListedLifetime::Unnamed
    );
}

/// The owner's complete list can reach the node while the unit still waits for the owner's answer,
/// and the node can read the list itself for a branch it lacks. Either is a list the owner had after
/// the unit asked, so the unit goes by it from then on.
#[nervix_primitives::test]
async fn a_complete_list_decides_from_its_arrival_on() {
    let node = Node::new();
    let mut owner = SilentOwner::beside(&node.runtime).await;
    let acme = string_branch_key("tenant", "acme").assured("one field forms a branch key");
    let partition = node.runtime.install_test_branch_partition(
        &node.domain,
        &node.parametrizer,
        Unit::SINGLE,
        owner.node.clone(),
        [(acme.clone(), FORMER)],
    );

    let mut confirmation = node.ask();
    owner.until_asked_about_its_table().await;
    partition.replace(2, [(acme, PRESENT)]);
    assert!(confirmation.own_list_decides());
    assert_eq!(
        node.says(&confirmation, "acme", PRESENT),
        ListedLifetime::Named
    );
    assert_eq!(
        node.says(&confirmation, "acme", FORMER),
        ListedLifetime::Unnamed
    );
    assert!(
        confirmation.progressed().now_or_never().is_none(),
        "the owner has yet to answer"
    );

    owner.confirm_table();
    timeout(Duration::from_secs(30), confirmation.progressed())
        .await
        .assured("the owner confirms its table");
    assert!(confirmation.is_settled());
}

/// While the partition count changes, the list of the unit's own partition has every key that the
/// new count gives the unit. A branch the unit still holds for another partition can be in any
/// list. So the unit goes by its own list once that one's owner confirmed it, however long the owner
/// of another partition is away.
#[nervix_primitives::test]
async fn a_unit_goes_by_its_own_list_while_another_owner_is_away() {
    let node = Node::new();
    let mut owner = SilentOwner::beside(&node.runtime).await;
    let epoch = changed_epoch(direct(1), direct(2));
    install_test_domain_revision(
        &node.runtime,
        &node.domain,
        ExecutionRevision::from_scheduled(&scheduled(&epoch))
            .assured("the test fixture schedules a complete domain revision"),
        DomainRoutingSnapshot::default(),
    );
    let transition = UnitPartitionTransition {
        parametrizer: node.parametrizer.clone(),
        epoch: epoch.number,
        current: RelayPartitioning::of_partitions(epoch.partitions),
        previous: RelayPartitioning::of_partitions(direct(1)),
        holding: Default::default(),
        unit: Unit::partition(0),
    };
    let mut own_key = None;
    let mut other_key = None;
    for number in 0..256 {
        let key = string_branch_key("tenant", &format!("tenant-{number}"));
        if transition.misplaces(&key) {
            other_key = key;
        } else {
            own_key = key;
        }
    }
    let own_key = own_key.assured("one of 256 keys falls into the first of two partitions");
    let other_key = other_key.assured("one of 256 keys falls into the second of two partitions");
    let install = |unit, owner, key: &BranchKey| {
        let partition = node.runtime.install_test_branch_partition_of_epoch(
            &node.domain,
            &node.parametrizer,
            unit,
            transition.epoch,
            owner,
        );
        partition.replace(1, [(key.clone(), PRESENT)]);
        partition
    };
    let _own = install(Unit::partition(0), owner.node.clone(), &own_key);
    let other = install(Unit::partition(1), named("node-3"), &other_key);
    let says = |confirmation: &ListConfirmation, key: &BranchKey, incarnation| {
        UnitBranchLists::new(
            &node.runtime,
            &node.domain,
            &node.parametrizer,
            Some(&transition),
            confirmation,
        )
        .find(&Some(key.clone()), incarnation)
    };

    let mut confirmation = ListConfirmation::ask(
        &node.runtime,
        &node.domain,
        &node.parametrizer,
        transition.unit,
        Some(&transition),
    );
    owner.until_asked_about_its_table().await;
    assert_eq!(
        says(&confirmation, &own_key, PRESENT),
        ListedLifetime::Unknown
    );

    owner.confirm_table();
    timeout(Duration::from_secs(30), confirmation.progressed())
        .await
        .assured("the owner of the unit's own partition confirms its table");
    assert!(!confirmation.is_settled(), "nobody confirms the other list");
    assert_eq!(
        says(&confirmation, &own_key, PRESENT),
        ListedLifetime::Named
    );
    assert_eq!(
        says(&confirmation, &own_key, FORMER),
        ListedLifetime::Unnamed
    );
    assert_eq!(
        says(&confirmation, &other_key, FORMER),
        ListedLifetime::Unknown,
        "no list may end a branch of another partition yet"
    );

    other.replace(2, [(other_key.clone(), PRESENT)]);
    assert_eq!(
        says(&confirmation, &other_key, FORMER),
        ListedLifetime::Unnamed,
        "the other owner's complete list came after the unit asked"
    );
}
