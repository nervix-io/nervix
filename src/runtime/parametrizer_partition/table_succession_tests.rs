//! How a branch ended that the next table of its partition does not name.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of what a node takes such an end for. The partition's owner decided it, or the
//!   owner was lost and the next one went on from a copy of the registry that is older than the
//!   branch. They cover an owner that goes on, one that begins anew, what the last table said of
//!   the branch, and a branch that no table has named on this node. Also of a table that this node
//!   reads in pages of two owners.
//! - **Depends on.** Installed partition services, the tables and decisions of their owners, and a
//!   loopback peer that answers as an owner.
//! - **Must not know.** What a unit does with its part of a branch that ended, or what it reports.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;

use super::{
    counted_ahead_tests::{by_tenant, node},
    tests::{at, tenant},
    *,
};
use crate::{
    application::test_fixtures::TestCertificateAuthority,
    runtime::{
        branch_work::BranchEnd,
        test_fixtures::{attach_loopback_cluster_over, domain, schedule_parametrizer},
    },
};

/// The node that owns the partition until it is lost.
const LOST: &str = "node-2";
/// The node that owns the partition next.
const NEXT: &str = "node-3";

/// Installs the partition's service on this node as a schedule does that names `owner`, in place of
/// the one it has. The owner's table has not arrived.
fn follow(runtime: &Runtime, owner: &str) -> TestBranchPartition {
    runtime.install_test_branch_partition_without_table(
        &domain("default"),
        &by_tenant(),
        Unit::SINGLE,
        node(owner),
    )
}

/// The count that every part of the branch of tenant `name` shares on this node.
fn count_of(partition: &TestBranchPartition, name: &str, incarnation: u64) -> BranchWork {
    let view = partition.service.view.load();
    let count = view
        .work(&tenant(name), incarnation)
        .expect("the view knows the branch");
    count.clone()
}

/// The next owner goes on from a copy of the registry, which names every branch that lived when it
/// was made. It lacks `gamma`, which the lost owner had ended by then, and `beta`, which began
/// later. The server of the lost owner can also come back at once and own the partition again.
#[nervix_primitives::test]
async fn a_branch_that_began_after_the_next_owners_copy_is_lost() {
    for next in [NEXT, LOST] {
        let runtime = Runtime::default();
        let lost = follow(&runtime, LOST);
        lost.replace(
            4,
            [
                (tenant("acme"), 1),
                (tenant("gamma"), 3),
                (tenant("beta"), 4),
            ],
        );
        let acme = count_of(&lost, "acme", 1);
        let gamma = count_of(&lost, "gamma", 3);
        let beta = count_of(&lost, "beta", 4);

        let next = follow(&runtime, next);
        assert_eq!(beta.end(), None, "the next owner has said nothing yet");
        next.replace_recovered(recovered_table_start(3, at(10)), 3, [(tenant("acme"), 1)]);

        assert_eq!(acme.end(), None);
        assert_eq!(gamma.end(), Some(BranchEnd::Decided));
        assert_eq!(beta.end(), Some(BranchEnd::Lost));
    }
}

/// A node reads the whole table again when it missed one of the owner's decisions, and a schedule
/// can put another service of the same owner in place of the one it has. The owner itself went on,
/// so it ended whatever its table does not name any more.
#[nervix_primitives::test]
async fn a_branch_that_an_owner_which_went_on_does_not_name_is_not_lost() {
    for scheduled_again in [false, true] {
        let runtime = Runtime::default();
        let mut partition = follow(&runtime, NEXT);
        let start = recovered_table_start(3, at(10));
        partition.replace_recovered(start, 4, [(tenant("beta"), 4)]);
        let beta = count_of(&partition, "beta", 4);

        if scheduled_again {
            partition = follow(&runtime, NEXT);
        }
        partition.replace_recovered(start, 5, []);

        assert_eq!(beta.end(), Some(BranchEnd::Decided));
    }
}

/// The lost owner was ending `beta`, and had handed `gamma` to the partition that its key moves to.
/// Neither is missing for want of a copy that names it.
#[nervix_primitives::test]
async fn a_branch_that_the_lost_owner_was_ending_is_not_lost() {
    let runtime = Runtime::default();
    let lost = follow(&runtime, LOST);
    lost.replace(5, [(tenant("beta"), 4), (tenant("gamma"), 5)]);
    lost.publish(6, [(tenant("beta"), 4, BranchDecisionKind::Drain)]);
    lost.publish(7, [(tenant("gamma"), 5, BranchDecisionKind::Release)]);
    let beta = count_of(&lost, "beta", 4);
    let gamma = count_of(&lost, "gamma", 5);

    follow(&runtime, NEXT).replace_recovered(recovered_table_start(3, at(10)), 3, []);

    assert_eq!(beta.end(), Some(BranchEnd::Decided));
    assert_eq!(gamma.end(), Some(BranchEnd::Decided));
}

/// By the time this node reads the next owner's table, that owner can have begun a new branch for
/// the lost one's key.
#[nervix_primitives::test]
async fn a_lost_branch_is_lost_although_its_key_has_a_new_one() {
    let runtime = Runtime::default();
    let lost = follow(&runtime, LOST);
    lost.replace(4, [(tenant("beta"), 4)]);
    let former = count_of(&lost, "beta", 4);

    let next = follow(&runtime, NEXT);
    let branches = [(tenant("acme"), 4), (tenant("beta"), 5)];
    next.replace_recovered(recovered_table_start(3, at(10)), 5, branches);

    assert_eq!(former.end(), Some(BranchEnd::Lost));
    assert_eq!(count_of(&next, "beta", 5).end(), None);
}

/// The partition can move on again before the table of its next owner reached this node. What this
/// node knows is still the lost owner's last table, and what the third one began with.
#[nervix_primitives::test]
async fn a_lost_branch_is_lost_although_one_owners_table_never_came() {
    let runtime = Runtime::default();
    let lost = follow(&runtime, LOST);
    lost.replace(4, [(tenant("beta"), 4)]);
    let beta = count_of(&lost, "beta", 4);

    follow(&runtime, NEXT);
    let third = follow(&runtime, "node-1");
    third.replace_recovered(recovered_table_start(3, at(10)), 3, []);

    assert_eq!(beta.end(), Some(BranchEnd::Lost));
}

/// A unit that takes over restores its branches before any table of the partition reached its node,
/// so the first one that comes tells nothing of a branch it does not name. The owner began at 10 ms
/// with the registry as it was at revision 2. It never knew of a branch with a higher number that
/// was active before then. A branch that was active later is one that it began itself, and ended.
#[nervix_primitives::test]
async fn an_owner_began_without_a_later_branch_that_was_active_before_it() {
    let runtime = Runtime::default();
    let partition = follow(&runtime, NEXT);
    let restored = partition.count_ahead(&tenant("beta"), 3);
    let began_without = |incarnation, millis| {
        let view = partition.service.view.load();
        view.began_without(incarnation, at(millis))
    };
    assert!(!began_without(3, 9), "no table has said anything yet");

    partition.replace_recovered(recovered_table_start(2, at(10)), 3, []);

    assert_eq!(restored.end(), Some(BranchEnd::Unknown));
    assert!(began_without(3, 9));
    assert!(!began_without(2, 9), "the registry knew of the branch");
    assert!(!began_without(3, 10), "the owner may have begun the branch");
    assert!(!began_without(3, 11));

    let without_a_time = BranchTableStart {
        at: None,
        ..recovered_table_start(2, at(10))
    };
    partition.replace_recovered(without_a_time, 3, []);
    assert!(!began_without(3, 9), "nobody can tell the two apart");
}

/// The owner's server can begin anew while this node reads the table in pages, and the new table
/// can have the version and the size of the one before. The pages do not fit together then, so this
/// node takes neither.
#[nervix_primitives::test]
async fn pages_of_two_owners_make_no_table() {
    let runtime = Runtime::default();
    let authority = TestCertificateAuthority::generate();
    let owner = authority.interconnect("test", &node(LOST)).await;
    owner
        .register_handler::<BranchTablePageRequest, _, _>(|_context, request| async move {
            let (start, name, incarnation) = match request.offset {
                0 => (test_table_start(), "acme", 1),
                _ => (recovered_table_start(1, at(10)), "beta", 2),
            };
            let entry = BranchTableEntryWire {
                key: BranchKey::to_remote_key(&Some(tenant(name))),
                incarnation,
                standing: BranchTableStanding::Living,
                wasm: BranchWasmStates::none(),
            };
            BranchOwnershipResponse {
                result: Ok(BranchOwnershipAnswer::Table {
                    start,
                    version: 2,
                    total: 2,
                    entries: vec![entry],
                }),
            }
        })
        .assured("the test registers the handler once");
    let local = authority.interconnect("test", &node("node-1")).await;
    local.register_outbound_target(node(LOST), owner.local_addr().into());
    attach_loopback_cluster_over(&runtime, &node("node-1"), local).await;
    schedule_parametrizer(&runtime, &domain("default"));
    let partition = follow(&runtime, LOST);

    let refusal = runtime
        .refresh_partition_view(&partition.service)
        .await
        .expect_err("the two pages are of two tables");

    assert!(matches!(
        refusal.current_context(),
        BranchOwnershipError::UnexpectedAnswer
    ));
    assert!(partition.service.view.load().owner.is_none());
}
