//! The lifetimes of the parts a node keeps in its branches.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests of how a branch's container is created, carried across replaced tables
//!   and services, linked to an earlier lifetime and released with its last part.
//! - **Depends on.** The partition's published view and the follower units read it through.
//! - **Must not know.** Production control-plane orchestration or how a unit runs its parts.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;

use super::{super::*, *};
use crate::runtime::test_fixtures::{domain, named, string_branch_key};

/// A node's view of one partition, the follower of a unit in it, and that unit's graph node.
struct Followed {
    runtime: Runtime,
    domain: DomainName,
    partition: TestBranchPartition,
    follower: FollowedPartition,
    node: NodeRef,
}

impl Followed {
    fn new(branches: impl IntoIterator<Item = (BranchKey, u64)>) -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        let parametrizer = named::<ParametrizerName>("by_tenant");
        let partition = runtime.install_test_branch_partition(
            &domain,
            &parametrizer,
            Unit::SINGLE,
            named("node-1"),
            branches,
        );
        let follower = FollowedPartition::new(&runtime, &domain, &parametrizer, Unit::SINGLE);
        Self {
            runtime,
            domain,
            partition,
            follower,
            node: NodeRef::new(ModelKind::Generator, named::<ModelName>("synth")),
        }
    }

    fn parts(&self, key: &BranchKey) -> Option<BranchParts> {
        self.follower.current()?.parts(key)
    }

    /// Puts this unit's part into `key`'s branch, as instantiating the branch does.
    fn instantiate(&self, key: &BranchKey) -> BranchParts {
        let parts = self.parts(key).assured("the view names the branch");
        parts.with_part_or_install(&self.node, part, |_| ());
        parts
    }

    fn branches(&self) -> usize {
        let view = self
            .follower
            .current()
            .assured("the partition is installed");
        view.decided().count()
    }
}

fn part() -> NodePart {
    NodePart::Generator(GeneratorBranchTaskState::new(None, 1))
}

fn tenant(name: &str) -> BranchKey {
    string_branch_key("tenant", name).assured("a test key has one field")
}

/// A complete table from the owner replaces every decision and keeps the part of a branch in the
/// same lifetime, so a follower that missed a change loses no state.
#[test]
fn a_replaced_table_keeps_the_part_of_the_same_lifetime() {
    let (acme, globex) = (tenant("acme"), tenant("globex"));
    let unit = Followed::new([(acme.clone(), 3)]);
    let held = unit.instantiate(&acme);

    unit.partition
        .replace(5, [(acme.clone(), 3), (globex.clone(), 4)]);

    let kept = unit.parts(&acme).assured("the table still names acme");
    assert!(kept.same(&held), "the container is the same one");
    let fresh = unit.parts(&globex).assured("the table names globex");
    assert!(fresh.is_empty(), "a new branch begins without a part");
}

/// A removed branch no longer counts as one, and its entry leaves the view only once the unit has
/// ended its part.
#[test]
fn a_removed_branch_leaves_the_view_with_its_last_part() {
    let acme = tenant("acme");
    let unit = Followed::new([(acme.clone(), 3)]);
    let held = unit.instantiate(&acme);

    unit.partition
        .publish(2, [(acme.clone(), 3, BranchDecisionKind::Remove)]);
    assert_eq!(unit.branches(), 0, "a removed branch is no branch any more");
    unit.follower.release_removed(&acme);
    assert!(
        unit.parts(&acme).is_some_and(|parts| parts.same(&held)),
        "the part can still be reached to be stopped"
    );

    drop(held.take(&unit.node));
    unit.follower.release_removed(&acme);
    assert!(unit.parts(&acme).is_none(), "nothing is left of the branch");
}

/// A branch without a part leaves the view in the decision that removes it.
#[test]
fn a_removed_branch_that_holds_nothing_leaves_at_once() {
    let acme = tenant("acme");
    let unit = Followed::new([(acme.clone(), 3)]);
    unit.partition
        .publish(2, [(acme.clone(), 3, BranchDecisionKind::Remove)]);
    assert!(unit.parts(&acme).is_none());
}

/// A key that returns gets a container of its own, and the part of its earlier lifetime stays
/// reachable from it until that part has ended.
#[test]
fn a_returning_key_keeps_its_earlier_part_reachable_until_it_ends() {
    let acme = tenant("acme");
    let unit = Followed::new([(acme.clone(), 3)]);
    let old = unit.instantiate(&acme);

    unit.partition.publish(
        2,
        [
            (acme.clone(), 3, BranchDecisionKind::Remove),
            (acme.clone(), 7, BranchDecisionKind::Create),
        ],
    );
    let new = unit.parts(&acme).assured("the key has a new branch");
    assert_eq!(new.incarnation(), 7);
    assert!(!new.same(&old));
    assert!(
        new.holding(&unit.node)
            .is_some_and(|parts| parts.same(&old)),
        "the unit finds the part it has yet to stop"
    );

    unit.instantiate(&acme);
    assert!(
        new.holding(&unit.node)
            .is_some_and(|parts| parts.same(&new)),
        "the newest lifetime that holds a part comes first"
    );
    let earlier = new.earlier_holding(&unit.node).assured("the old part");
    drop(earlier.take(&unit.node));
    new.unlink_empty_earlier();
    assert!(new.earlier_holding(&unit.node).is_none());
}

/// A branch that replaced an earlier lifetime of its key leaves the view with its last part, so a
/// key that keeps returning leaves nothing behind.
#[test]
fn a_returning_key_leaves_the_view_when_its_last_lifetime_ends() {
    let acme = tenant("acme");
    let unit = Followed::new([(acme.clone(), 3)]);
    let old = unit.instantiate(&acme);
    unit.partition.publish(
        2,
        [
            (acme.clone(), 3, BranchDecisionKind::Remove),
            (acme.clone(), 7, BranchDecisionKind::Create),
        ],
    );
    drop(old.take(&unit.node));
    let new = unit.instantiate(&acme);
    unit.partition
        .publish(3, [(acme.clone(), 7, BranchDecisionKind::Remove)]);

    drop(new.take(&unit.node));
    unit.follower.release_removed(&acme);

    assert!(new.is_empty(), "an ended lifetime holds nothing");
    assert!(unit.parts(&acme).is_none(), "nothing is left of the key");
}

/// A unit that restores a lifetime before the owner's table arrives holds its part without making a
/// branch of it. The table that then names the same lifetime adopts that part.
#[test]
fn a_lifetime_held_before_its_table_is_no_branch_until_the_owner_names_it() {
    let acme = tenant("acme");
    let unit = Followed::new([]);
    let held = unit
        .follower
        .hold(&acme, 3)
        .assured("the partition is installed");
    held.with_part_or_install(&unit.node, part, |_| ());
    assert_eq!(
        unit.branches(),
        0,
        "only the owner decides that a branch exists"
    );
    let again = unit
        .follower
        .hold(&acme, 3)
        .assured("the partition is installed");
    assert!(again.same(&held), "one lifetime has one container");

    unit.partition.replace(2, [(acme.clone(), 3)]);
    assert_eq!(unit.branches(), 1);
    assert!(unit.parts(&acme).is_some_and(|parts| parts.same(&held)));
}

/// A unit can restore a lifetime the partition has since replaced. The owner's decision about the
/// key stands, and the unit still finds the restored part to stop it.
#[test]
fn a_restored_older_lifetime_never_hides_the_owners_decision() {
    let acme = tenant("acme");
    let unit = Followed::new([(acme.clone(), 7)]);
    let held = unit
        .follower
        .hold(&acme, 3)
        .assured("the partition is installed");
    held.with_part_or_install(&unit.node, part, |_| ());

    let view = unit
        .follower
        .current()
        .assured("the partition is installed");
    let entry = view.entry(&acme).assured("the branch still exists");
    assert_eq!(entry.incarnation, 7);
    let decided = unit.parts(&acme).assured("the view names acme");
    assert_eq!(decided.incarnation(), 7);
    let holding = decided.holding(&unit.node).assured("the restored part");
    assert!(holding.same(&held));
}

/// A partition's new service on the node, as a new epoch or owner installs it, takes over the parts
/// of the one it replaces and wakes the follower, which then follows the new one.
#[nervix_primitives::test]
async fn a_replaced_service_hands_its_parts_to_the_next() {
    let acme = tenant("acme");
    let mut unit = Followed::new([(acme.clone(), 3)]);
    let held = unit.instantiate(&acme);
    let replaced = unit
        .runtime
        .installed_branch_partition(&unit.domain, &named("by_tenant"), Unit::SINGLE)
        .assured("the test partition is installed");
    let next = ParametrizerPartitionService::new(
        replaced.subject.clone(),
        None,
        named("node-2"),
        tenant_order(),
        2,
        unit.runtime.test_partition_clock(&unit.domain),
        ServiceOrigin {
            replaced: Some(&*replaced),
            freeze: replaced.freeze.clone(),
            parametrizer_changes: replaced.parametrizer_changes.clone(),
            ..ServiceOrigin::default()
        },
    );
    unit.follower
        .view()
        .assured("the first service is followed");
    unit.runtime.install_partition_service(&next);

    nervix_primitives::time::timeout(std::time::Duration::from_secs(30), unit.follower.changed())
        .await
        .assured("the replaced service wakes its follower at once");
    assert!(unit.parts(&acme).is_some_and(|parts| parts.same(&held)));

    let table = test_fixtures::owners_test_table(named("node-2"), 1, [(acme.clone(), 3)]);
    let held_table = next
        .take_news(
            &named("node-2"),
            &BranchPublicationRequest::ReplaceTable {
                subject: next.subject.clone(),
                version: 1,
            },
            FormerViews::default,
            |_| std::future::ready(Ok(table.clone())),
        )
        .await
        .assured("the scheduled owner's complete table installs");
    assert_eq!(held_table.version, Some(1));
    assert!(
        unit.parts(&acme).is_some_and(|parts| parts.same(&held)),
        "the new owner's table keeps the part"
    );
}

/// Only one task builds a graph node's part in a branch incarnation at a time: a concurrent caller
/// receives a completion token, an in-flight build is invisible to `holding` and `with_part`, and
/// either finishing or dropping the reservation wakes waiting callers.
#[test]
fn begin_building_serializes_concurrent_builds_and_wakes_waiters() {
    let acme = tenant("acme");
    let unit = Followed::new([(acme.clone(), 3)]);
    let parts = unit.parts(&acme).assured("the view names acme");

    let BeginPartBuild::Claimed(guard) = parts.begin_building(&unit.node) else {
        panic!("first caller should claim the build reservation");
    };
    assert!(
        parts.holding(&unit.node).is_none(),
        "an in-flight build is not yet an installed part"
    );
    assert!(
        !parts.is_empty(),
        "an in-flight build keeps the parts container alive in the view"
    );
    let BeginPartBuild::InProgress(cancelled_wait) = parts.begin_building(&unit.node) else {
        panic!("second caller should see the in-flight build");
    };
    assert!(!cancelled_wait.is_cancelled());

    // Dropping the guard without finishing clears the reservation and wakes waiters.
    drop(guard);
    assert!(cancelled_wait.is_cancelled());
    assert!(parts.is_empty());

    // A new caller can now claim, install, and wake its waiter.
    let BeginPartBuild::Claimed(guard) = parts.begin_building(&unit.node) else {
        panic!("caller after dropped guard should claim the reservation");
    };
    let BeginPartBuild::InProgress(finished_wait) = parts.begin_building(&unit.node) else {
        panic!("concurrent caller should observe the new build");
    };
    guard.finish(part());
    assert!(finished_wait.is_cancelled());
    assert!(parts.holding(&unit.node).is_some());
    assert!(matches!(
        parts.begin_building(&unit.node),
        BeginPartBuild::AlreadyHeld
    ));
}
