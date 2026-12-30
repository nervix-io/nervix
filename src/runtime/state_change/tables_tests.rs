//! Which branches a statement covers by the branch tables of its unit's node, and what it waits for
//! before it goes by them.
//!
//! Layer: test harness.
//!
//! - **Owns.** The branches a statement covers whose node missed that they began or moved, how often
//!   a statement asks the owners of the tables, what makes it ask them again, who else waits for
//!   their answers, and what ends its wait.
//! - **Depends on.** A unit as a statement reaches it, the services of the partitions that name the
//!   unit's branches, and their owner on another node, which answers once a test lets it.
//! - **Must not know.** What state a branch keeps, or how a statement's next run learns what an
//!   earlier one had confirmed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::pin::pin;

use futures_util::{future::join, poll};
use meticulous::OptionExt as _;
use nervix_models::{PartitionEpochNumber, ResolvedParametrizerPartitions, Unit};
use nervix_primitives::{sync::Arc, task::yield_now, time::timeout};

use super::{
    super::{
        ChangeTurn, SelectedRows,
        keys::tests::{PlayedUnit, WAIT, forget_one_key, two_branches},
        moves::RangeVisits,
        page::{ChangePage, KeyRange, NextPage},
    },
    *,
};
use crate::runtime::{
    BranchKey, RelayPartitioning, UnitRestore,
    parametrizer_partition::{
        TestBranchPartition, tenant_order,
        transition_tests::{direct, inherited},
    },
    partition_claims::UnitPartitionTransition,
    test_fixtures::{SilentOwner, named},
};

/// The partitions between which the tests' changes of the count move branches. They go from two
/// partitions to one, which the unit runs.
const FORMER: [Unit; 2] = [Unit::partition(0), Unit::partition(1)];

/// Every branch key there is.
const EVERYTHING: KeyRange = KeyRange {
    after: None,
    through: None,
};

/// A unit whose branches are named by partitions that another node owns, as a statement reaches it.
struct FollowingUnit {
    played: PlayedUnit,
    owner: SilentOwner,
}

/// The change from two partitions to one, as the unit takes part in it, with what its node has of
/// each partition.
struct Change {
    own: TestBranchPartition,
    /// The partition of the previous count that the branches of a test come from.
    former: TestBranchPartition,
    /// The other partition of that count, which never has a branch.
    bystander: TestBranchPartition,
}

impl Change {
    fn partitions(&self) -> [&TestBranchPartition; 3] {
        [&self.own, &self.former, &self.bystander]
    }
}

impl FollowingUnit {
    /// A unit of the one partition of its count, whose table here names `keys`.
    async fn knowing(keys: &[BranchKey]) -> (Self, TestBranchPartition) {
        let played = PlayedUnit::new(&[]);
        let owner = SilentOwner::beside(&played.supervisor.runtime).await;
        let following = Self { played, owner };
        let own = following.follow(Unit::SINGLE, keys);
        (following, own)
    }

    /// The same while the count changes to that one partition, whose table names `own`, from two
    /// others, of which the last one's table names `former`.
    async fn in_change(
        partitions: fn(u16) -> ResolvedParametrizerPartitions,
        own: &[BranchKey],
        former: &[BranchKey],
    ) -> (Self, Change) {
        let (mut following, own) = Self::knowing(own).await;
        let transition = UnitPartitionTransition {
            parametrizer: named("test_branch"),
            epoch: PartitionEpochNumber::FIRST,
            current: RelayPartitioning::of_partitions(partitions(1)),
            previous: RelayPartitioning::of_partitions(partitions(2)),
            holding: Default::default(),
            unit: Unit::SINGLE,
        };
        let [bystander, giving] = FORMER;
        let change = Change {
            own,
            former: following.follow(giving, former),
            bystander: following.follow(bystander, &[]),
        };
        for partition in change.partitions() {
            partition.enter_transition(&following.played.supervisor.runtime, &transition);
        }
        following.played.unit.transition = Some(transition);
        (following, change)
    }

    /// This node follows `partition`, whose owner is the other node, by a table that names `keys`.
    fn follow(&self, partition: Unit, keys: &[BranchKey]) -> TestBranchPartition {
        let supervisor = &self.played.supervisor;
        supervisor.runtime.install_test_branch_partition(
            &supervisor.domain,
            &named("test_branch"),
            partition,
            self.owner.node.clone(),
            keys.iter().map(|key| (key.clone(), 1)),
        )
    }

    /// Whether this node can list the branches of `partition`, as a read of the unit's state does.
    fn lists(&self, partition: Unit) -> bool {
        let supervisor = &self.played.supervisor;
        supervisor
            .runtime
            .settled_branch_table(&supervisor.domain, &named("test_branch"), partition)
            .is_ok()
    }

    /// Has the owner confirm the tables of the unit for one statement, once `beside` is done and no
    /// sooner.
    async fn confirm_beside(&self, beside: impl Future<Output = ()>) -> ConfirmedBranchTables {
        self.owner.fall_silent();
        let stop = CancellationToken::new();
        let answered = async {
            beside.await;
            self.owner.confirm_table();
        };
        let both = join(self.played.unit.confirm_branch_tables(&stop), answered);
        let (confirmation, ()) = timeout(WAIT, both)
            .await
            .expect("the owner answers the statement");
        let TablesConfirmation::Confirmed(tables) = confirmation else {
            panic!("nothing ends the statement or its unit, but {confirmation:?}");
        };
        tables
    }

    /// The branches that a statement without a condition covers in its unit by the tables
    /// `confirmed`, or nothing when it has to have them confirmed first.
    async fn covered_by(&self, confirmed: Option<ConfirmedBranchTables>) -> Option<Vec<BranchKey>> {
        let tables = self
            .played
            .unit
            .confirmed_tables(&named("test_branch"), confirmed.as_ref())?;
        let page = ChangePage::of_tables(&tables, &EVERYTHING, None).await;
        let mut covered = Vec::new();
        for position in page.open() {
            let key = page.key(position).clone();
            covered.push(key.assured("the unit runs parametrized"));
        }
        Some(covered)
    }
}

/// The branches of `keys`, each in its first lifetime.
fn living(keys: &[BranchKey]) -> Vec<(BranchKey, u64)> {
    keys.iter().map(|key| (key.clone(), 1)).collect()
}

/// The partition's owner began the branch of the second key while this node was out of its reach, so
/// the table here lacks it, and nothing on the node says so. A statement that changes every branch
/// covers it all the same: it has the owner confirm the table first.
#[nervix_primitives::test]
async fn a_statement_covers_a_branch_that_began_while_its_node_was_out_of_reach() {
    let keys = two_branches();
    let (following, own) = FollowingUnit::knowing(&keys[..1]).await;
    assert_eq!(
        following.covered_by(None).await,
        None,
        "nobody has confirmed the table for this statement"
    );

    let confirmed = following
        .confirm_beside(own.receive_complete_table(7, living(&keys)))
        .await;

    assert_eq!(confirmed.partitions, ConfirmedPartitions::Own);
    assert_eq!(
        following.covered_by(Some(confirmed)).await,
        Some(keys.to_vec())
    );
}

/// The second key's branch moved to the unit's partition while this node was out of reach of that
/// partition's owner, and the node heard only that the branch left the former one. So no table here
/// names it. A statement that changes every branch covers it, however keys get their partitions.
#[nervix_primitives::test]
async fn a_statement_covers_a_branch_that_moved_while_its_node_was_out_of_reach() {
    for partitions in [direct, inherited] {
        let keys = two_branches();
        let [stays, moved] = &keys;
        let known = std::slice::from_ref(stays);
        let moving = std::slice::from_ref(moved);
        let (following, change) = FollowingUnit::in_change(partitions, known, moving).await;
        change.former.give_away(2, moved, 1);

        let confirmed = following
            .confirm_beside(change.own.receive_complete_table(7, living(&keys)))
            .await;

        assert_eq!(confirmed.partitions, ConfirmedPartitions::EachInChange);
        assert_eq!(
            following.covered_by(Some(confirmed)).await,
            Some(keys.to_vec()),
            "{:?}",
            partitions(1)
        );
    }
}

/// The second key's branch moves to the unit's partition after the owners confirmed the tables, and
/// again this node hears only that it left the former one. Where a key's fingerprint tells its
/// partition, the statement also goes by the former partition's table, which notes who left it.
/// Otherwise it goes by the table of the unit's own partition alone. That one lacks the branch, so
/// the statement has it confirmed again once the unit takes the branch over.
#[nervix_primitives::test]
async fn a_statement_covers_a_branch_that_moves_after_the_owners_confirmed_the_tables() {
    for partitions in [direct, inherited] {
        let keys = two_branches();
        let [stays, moved] = &keys;
        let known = std::slice::from_ref(stays);
        let moving = std::slice::from_ref(moved);
        let (following, change) = FollowingUnit::in_change(partitions, known, moving).await;
        let mut confirmed = following.confirm_beside(std::future::ready(())).await;
        let supervisor = &following.played.supervisor;
        let transition = following.played.unit.transition.as_ref();
        let transition = transition.assured("the unit takes part in the change");

        supervisor
            .runtime
            .expect_taken_branch(&supervisor.domain, transition, moved);
        change.former.give_away(2, moved, 1);
        for partition in [FORMER[0], FORMER[1], Unit::SINGLE] {
            assert!(
                following.lists(partition),
                "a read finds the branch without the owners' answer"
            );
        }

        if transition.needs_key_lookup() {
            assert_eq!(following.covered_by(Some(confirmed)).await, None);
            confirmed = following
                .confirm_beside(change.own.receive_complete_table(7, living(&keys)))
                .await;
        }
        assert_eq!(
            following.covered_by(Some(confirmed)).await,
            Some(keys.to_vec()),
            "{:?}",
            partitions(1)
        );
    }
}

/// The owner that took the second key's branch over was lost for good before any replica of its
/// table had the branch. The next owner takes the branch over again once asked, and until then the
/// former partition alone names it, as released. With `PARTITIONS n` the statement already covers
/// both via the former partition's table; with `PARTITIONS INHERITED` it reads the former
/// partition's catalog, asks the new owner to take the branch over, waits until the new owner has
/// it, and confirms the new table before proceeding.
#[nervix_primitives::test]
async fn a_statement_covers_a_branch_whose_next_partition_lost_its_owner() {
    for partitions in [direct, inherited] {
        let keys = two_branches();
        let [stays, moved] = &keys;
        let known = std::slice::from_ref(stays);
        let moving = std::slice::from_ref(moved);
        let (mut following, change) = FollowingUnit::in_change(partitions, known, moving).await;
        change.former.publish(
            2,
            [(
                moved.clone(),
                1,
                nervix_interconnect::BranchDecisionKind::Release,
            )],
        );
        following
            .owner
            .catalog_holds(FORMER[1], Unit::SINGLE, moving);

        let stop = CancellationToken::new();
        let confirmed = if partitions(1) == inherited(1) {
            following.owner.fall_silent();
            let unit = &following.played.unit;
            let owner = &mut following.owner;
            let own = &change.own;
            let answers = async {
                own.receive_complete_table(7, living(known)).await;
                owner.confirm_table();
                owner.until_asked_about_takeover().await;
                own.receive_complete_table(8, living(&keys)).await;
                owner.settle_takeover(moving);
            };
            let (confirmation, ()) =
                timeout(WAIT, join(unit.confirm_branch_tables(&stop), answers))
                    .await
                    .expect(
                        "the statement waits for takeover and completes once the new owner has \
                         the branch",
                    );
            let TablesConfirmation::Confirmed(tables) = confirmation else {
                panic!("nothing ends the statement or its unit, but {confirmation:?}");
            };
            tables
        } else {
            following
                .confirm_beside(change.own.receive_complete_table(7, living(known)))
                .await
        };

        assert_eq!(
            following.covered_by(Some(confirmed)).await,
            Some(keys.to_vec()),
            "{:?}",
            partitions(1)
        );
        if partitions(1) == inherited(1) {
            assert!(
                following.owner.times_asked_about_catalogs() > 0,
                "inherited transition reads the former partition's catalog for orphaned releases"
            );
            assert!(
                following.owner.times_asked_about_takeovers() > 0,
                "inherited transition asks the new owner to take over the missing branch"
            );
        } else {
            assert_eq!(
                following.owner.times_asked_about_catalogs(),
                0,
                "direct transition covers released branches directly without catalog reads"
            );
            assert_eq!(following.owner.times_asked_about_takeovers(), 0);
        }
    }
}

/// Under `PARTITIONS INHERITED`, when no peer holds an orphaned `Released` branch — because no
/// branch is released, or `own` already lists it, or another partition already keeps that
/// incarnation — confirmation makes zero catalog or takeover requests.
#[nervix_primitives::test]
async fn a_statement_makes_no_catalog_requests_when_no_branch_is_orphaned() {
    let keys = two_branches();
    let [stays, moved] = &keys;
    let known = std::slice::from_ref(stays);
    let moving = std::slice::from_ref(moved);

    // Case 1: no Released branches at all.
    let (following, _change) = FollowingUnit::in_change(inherited, known, moving).await;
    let confirmed = following.confirm_beside(std::future::ready(())).await;
    assert_eq!(following.owner.times_asked_about_catalogs(), 0);
    assert_eq!(following.owner.times_asked_about_takeovers(), 0);
    assert_eq!(
        following.covered_by(Some(confirmed)).await,
        Some(known.to_vec())
    );

    // Case 2: Released branch already listed in `own`.
    let (following, change) = FollowingUnit::in_change(inherited, &keys, moving).await;
    change.former.publish(
        2,
        [(
            moved.clone(),
            1,
            nervix_interconnect::BranchDecisionKind::Release,
        )],
    );
    let confirmed = following.confirm_beside(std::future::ready(())).await;
    assert_eq!(following.owner.times_asked_about_catalogs(), 0);
    assert_eq!(following.owner.times_asked_about_takeovers(), 0);
    assert_eq!(
        following.covered_by(Some(confirmed)).await,
        Some(keys.to_vec())
    );

    // Case 3: Released branch already kept (Living) at the same incarnation in another partition.
    let (following, change) = FollowingUnit::in_change(inherited, known, moving).await;
    change.former.publish(
        2,
        [(
            moved.clone(),
            1,
            nervix_interconnect::BranchDecisionKind::Release,
        )],
    );
    change
        .bystander
        .receive_complete_table(3, living(moving))
        .await;
    let confirmed = following.confirm_beside(std::future::ready(())).await;
    assert_eq!(following.owner.times_asked_about_catalogs(), 0);
    assert_eq!(following.owner.times_asked_about_takeovers(), 0);
    assert_eq!(
        following.covered_by(Some(confirmed)).await,
        Some(known.to_vec())
    );
}

/// When another partition holds an orphaned `Released` branch that was given to a third partition
/// (not to this unit's partition), the former partition's catalog for this unit is empty. The
/// statement confirms its own partition once more and proceeds without asking for a takeover.
#[nervix_primitives::test]
async fn a_statement_does_not_wait_for_an_orphaned_branch_given_to_another_partition() {
    let keys = two_branches();
    let [stays, moved] = &keys;
    let known = std::slice::from_ref(stays);
    let moving = std::slice::from_ref(moved);
    let (following, change) = FollowingUnit::in_change(inherited, known, moving).await;
    change.former.publish(
        2,
        [(
            moved.clone(),
            1,
            nervix_interconnect::BranchDecisionKind::Release,
        )],
    );
    following.owner.catalog_holds(FORMER[1], Unit::SINGLE, &[]);

    let confirmed = following.confirm_beside(std::future::ready(())).await;
    assert!(following.owner.times_asked_about_catalogs() > 0);
    assert_eq!(following.owner.times_asked_about_takeovers(), 0);
    assert_eq!(
        following.covered_by(Some(confirmed)).await,
        Some(known.to_vec())
    );
}

/// Waiting for a lost owner's branch — whether the new owner answers `Pending` or the catalog
/// owner is unreachable — holds up only this statement. Reads (`SHOW … STATE`) remain unblocked,
/// and cancelling the statement ends the wait immediately.
#[nervix_primitives::test]
async fn waiting_for_a_lost_owners_branch_is_cancellable_and_leaves_reads_unblocked() {
    let keys = two_branches();
    let [stays, moved] = &keys;
    let known = std::slice::from_ref(stays);
    let moving = std::slice::from_ref(moved);
    let (mut following, change) = FollowingUnit::in_change(inherited, known, moving).await;
    change.former.publish(
        2,
        [(
            moved.clone(),
            1,
            nervix_interconnect::BranchDecisionKind::Release,
        )],
    );
    following
        .owner
        .catalog_holds(FORMER[1], Unit::SINGLE, moving);
    following.owner.confirm_table();

    // Part 1: takeover returns Pending while the replacement owner has not recovered the key yet.
    let stop = CancellationToken::new();
    let mut confirming = pin!(following.played.unit.confirm_branch_tables(&stop));
    assert!(poll!(confirming.as_mut()).is_pending());
    let wait_for_takeover = following.owner.until_asked_about_takeover();
    nervix_primitives::select! {
        _ = confirming.as_mut() => panic!("statement must wait while takeover is pending"),
        () = wait_for_takeover => {}
    }
    assert!(poll!(confirming.as_mut()).is_pending());
    for partition in [FORMER[0], FORMER[1], Unit::SINGLE] {
        assert!(
            following.lists(partition),
            "reads and SHOW STATE never wait for a state change's takeover check"
        );
    }
    stop.cancel();
    assert_eq!(
        timeout(WAIT, confirming)
            .await
            .expect("cancelling ends the wait at once"),
        TablesConfirmation::Stopped
    );

    // Part 2: the catalog owner is unreachable/silent; reads still do not wait and cancel ends it.
    following.owner.silence_claims();
    let stop = CancellationToken::new();
    let mut confirming = pin!(following.played.unit.confirm_branch_tables(&stop));
    assert!(poll!(confirming.as_mut()).is_pending());
    yield_now().await;
    for partition in [FORMER[0], FORMER[1], Unit::SINGLE] {
        assert!(
            following.lists(partition),
            "reads and SHOW STATE stay unblocked while a claim owner is silent"
        );
    }
    stop.cancel();
    assert_eq!(
        timeout(WAIT, confirming)
            .await
            .expect("cancelling ends the silent-claim wait at once"),
        TablesConfirmation::Stopped
    );
    following.owner.answer_claims();
}

/// If the unit's own partition replaces its owner mid-statement (between pages) during an
/// inherited transition, the replacement service marks itself pending a given-branch check.
/// Reads (`SHOW … STATE`) stay unblocked, while the statement's next page sees an unconfirmed
/// table, re-runs confirmation, recovers the branch, and covers both keys.
#[nervix_primitives::test]
async fn a_statement_recovers_a_branch_after_a_mid_statement_owner_replacement() {
    let keys = two_branches();
    let [stays, moved] = &keys;
    let known = std::slice::from_ref(stays);
    let moving = std::slice::from_ref(moved);
    let (mut following, change) = FollowingUnit::in_change(inherited, &keys, moving).await;
    change.former.publish(
        2,
        [(
            moved.clone(),
            1,
            nervix_interconnect::BranchDecisionKind::Release,
        )],
    );
    following
        .owner
        .catalog_holds(FORMER[1], Unit::SINGLE, moving);

    // Page 1 confirms while the original owner still holds both branches.
    let confirmed = following.confirm_beside(std::future::ready(())).await;
    assert_eq!(
        following.covered_by(Some(confirmed)).await,
        Some(keys.to_vec())
    );

    // Now the owner of `own` is replaced mid-statement by a new service whose table lacks `moved`.
    let transition = following
        .played
        .unit
        .transition
        .as_ref()
        .assured("the unit takes part in the change")
        .clone();
    let replacement = following.follow(Unit::SINGLE, known);
    replacement.enter_transition_replacing(
        &following.played.supervisor.runtime,
        &transition,
        &change.own,
    );
    assert!(
        following.lists(Unit::SINGLE),
        "reads do not wait for the replacement owner's given-branch check"
    );
    assert_eq!(
        following.covered_by(Some(confirmed)).await,
        None,
        "a mid-statement owner replacement forces the next page to re-confirm"
    );

    // Re-confirming recovers `moved` before the next page proceeds.
    let stop = CancellationToken::new();
    let unit = &following.played.unit;
    let owner = &mut following.owner;
    let answers = async {
        owner.confirm_table();
        owner.until_asked_about_takeover().await;
        replacement.receive_complete_table(9, living(&keys)).await;
        owner.settle_takeover(moving);
    };
    let (confirmation, ()) = timeout(WAIT, join(unit.confirm_branch_tables(&stop), answers))
        .await
        .expect("re-confirmation recovers the lost branch after mid-statement failover");
    let TablesConfirmation::Confirmed(reconfirmed) = confirmation else {
        panic!("nothing ends the statement or its unit, but {confirmation:?}");
    };
    assert_eq!(
        following.covered_by(Some(reconfirmed)).await,
        Some(keys.to_vec())
    );
}

/// A statement changes a unit page by page. What the owner confirmed for it counts for each of these
/// pages, whichever of its runs changes them. The next statement asks the owner for itself.
#[nervix_primitives::test]
async fn a_statement_asks_the_owner_once_for_all_its_pages() {
    let keys = two_branches();
    let (following, _own) = FollowingUnit::knowing(&keys).await;
    following.owner.confirm_table();
    let FollowingUnit { played, owner } = following;
    let PlayedUnit {
        unit,
        mut supervisor,
        ..
    } = played;
    let mut branches = [&keys[0], &keys[1]].map(|key| supervisor.run(key, 1));
    let first = tenant_order().position(&keys[0]);
    let first = first.assured("the key is one tenant");
    let ranges = [
        KeyRange {
            after: None,
            through: Some(first.clone()),
        },
        KeyRange {
            after: Some(first),
            through: None,
        },
    ];
    let stop = CancellationToken::new();
    let visits = Arc::new(RangeVisits::default());
    let statement = async {
        let mut confirmed = None;
        for range in &ranges {
            loop {
                let page = unit
                    .change_placed_page(
                        &SelectedRows::Every,
                        range,
                        &visits,
                        confirmed.as_ref(),
                        &stop,
                    )
                    .await;
                if page.next == NextPage::Finished {
                    assert_eq!(page.counts.rows_changed, 1, "{page:?}");
                    break;
                }
                assert_eq!(page.next, NextPage::Unconfirmed, "{page:?}");
                assert_eq!(page.counts.branches_examined, 0, "{page:?}");
                match unit.confirm_branch_tables(&stop).await {
                    TablesConfirmation::Confirmed(tables) => confirmed = Some(tables),
                    ended => panic!("nothing ends the statement or its unit, but {ended:?}"),
                }
            }
        }
    };
    let beside = async {
        for branch in &mut branches {
            supervisor.answer_lookup().await;
            forget_one_key(branch).await;
        }
    };

    timeout(WAIT, join(statement, beside))
        .await
        .expect("the statement goes through both pages");

    assert_eq!(owner.times_asked_about_its_table(), 1);
    let next_statement = unit
        .change_placed_page(&SelectedRows::Every, &ranges[0], &visits, None, &stop)
        .await;
    assert_eq!(next_statement.next, NextPage::Unconfirmed);
}

/// Statements that change the same unit take turns. A statement that has yet to ask the owner does so
/// while another one has its turn, and waits for its own only with the answer.
#[nervix_primitives::test]
async fn a_statement_asks_the_owner_while_another_one_has_its_turn() {
    let keys = two_branches();
    let (following, _own) = FollowingUnit::knowing(&keys).await;
    let unit = &following.played.unit;
    let stop = CancellationToken::new();
    let visits = Arc::new(RangeVisits::default());
    let _turn_of_another = unit.turn.take().await;

    let unasked = unit.change_placed_page(&SelectedRows::Every, &EVERYTHING, &visits, None, &stop);
    let unasked = timeout(WAIT, unasked)
        .await
        .expect("the statement asks before its turn comes");
    let confirmed = following.confirm_beside(std::future::ready(())).await;
    let mut asked = pin!(unit.change_placed_page(
        &SelectedRows::Every,
        &EVERYTHING,
        &visits,
        Some(&confirmed),
        &stop,
    ));

    assert_eq!(unasked.next, NextPage::Unconfirmed);
    assert!(
        poll!(&mut asked).is_pending(),
        "the other statement still has its turn"
    );
}

/// While the count changes, one answer of each owner does not suffice: a branch can move between two
/// of them. So the statement asks each owner twice, and no more than that.
#[nervix_primitives::test]
async fn a_statement_asks_every_owner_of_a_change_twice() {
    let [stays, moves] = two_branches();
    for partitions in [direct, inherited] {
        let known = std::slice::from_ref(&stays);
        let moving = std::slice::from_ref(&moves);
        let (following, _change) = FollowingUnit::in_change(partitions, known, moving).await;

        let confirmed = following.confirm_beside(std::future::ready(())).await;

        assert_eq!(following.owner.times_asked_about_its_table(), 6);
        for _ in 0..3 {
            assert!(following.covered_by(Some(confirmed)).await.is_some());
        }
        assert_eq!(following.owner.times_asked_about_its_table(), 6);
    }
}

/// The owner of the unit's table is out of reach. The statement that needs its word waits. A read of
/// the unit's state does not, and neither does a statement for which the owner had confirmed the
/// table before.
#[nervix_primitives::test]
async fn nobody_else_waits_for_the_answer_a_statement_needs() {
    let keys = two_branches();
    let (following, _own) = FollowingUnit::knowing(&keys).await;
    let earlier = following.confirm_beside(std::future::ready(())).await;
    following.owner.fall_silent();
    let asked_before = following.owner.times_asked_about_its_table();

    let stop = CancellationToken::new();
    let mut waiting = pin!(following.played.unit.confirm_branch_tables(&stop));
    timeout(WAIT, async {
        while following.owner.times_asked_about_its_table() == asked_before {
            assert!(poll!(waiting.as_mut()).is_pending(), "nobody has answered");
            yield_now().await;
        }
    })
    .await
    .expect("the statement asks the owner");

    assert!(following.lists(Unit::SINGLE));
    assert_eq!(
        following.covered_by(Some(earlier)).await,
        Some(keys.to_vec())
    );
    assert!(poll!(waiting.as_mut()).is_pending());

    stop.cancel();
    assert_eq!(waiting.await, TablesConfirmation::Stopped);
}

/// The unit's task ends while its statement waits for an owner that is out of reach, as when the
/// unit moves or its node turns off. The wait ends with it. The unit's next task can run where the
/// node missed more, so what the owner confirmed before does not count there.
#[nervix_primitives::test]
async fn the_next_task_of_a_unit_has_its_tables_confirmed_anew() {
    let keys = two_branches();
    let (mut following, _own) = FollowingUnit::knowing(&keys).await;
    following.played.unit.turn = ChangeTurn::of_new_task();
    let running = following.played.unit.turn.held_by_task();
    let confirmed = following.confirm_beside(std::future::ready(())).await;
    following.owner.fall_silent();
    {
        let stop = CancellationToken::new();
        let mut waiting = pin!(following.played.unit.confirm_branch_tables(&stop));
        assert!(poll!(waiting.as_mut()).is_pending());
        drop(running);
        let ended = timeout(WAIT, waiting).await;
        assert_eq!(
            ended.expect("the end of the unit's task ends the wait"),
            TablesConfirmation::UnitEnded
        );
    }

    following.played.unit.turn = ChangeTurn::of_new_task();
    assert_eq!(following.covered_by(Some(confirmed)).await, None);
    let confirmed = following.confirm_beside(std::future::ready(())).await;
    assert_eq!(
        following.covered_by(Some(confirmed)).await,
        Some(keys.to_vec())
    );
}

/// The owner of a partition tells the nodes that follow it of its next change only. So a node that
/// returned has no table of a partition that another node decides about. The owner brings it the
/// table as the statement asks, and is asked again when it cannot answer yet.
#[nervix_primitives::test]
async fn a_node_without_a_table_gets_it_as_the_statement_asks() {
    let keys = two_branches();
    let (mut following, _replaced) = FollowingUnit::knowing(&keys).await;
    let supervisor = &following.played.supervisor;
    let own = supervisor
        .runtime
        .install_test_branch_partition_without_table(
            &supervisor.domain,
            &named("test_branch"),
            Unit::SINGLE,
            following.owner.node.clone(),
        );
    let stop = CancellationToken::new();
    let unit = &following.played.unit;
    let owner = &mut following.owner;
    let answers = async {
        owner.until_asked_about_its_table().await;
        owner.lose_graphs();
        owner.until_asked_about_its_table_times(2).await;
        own.receive_complete_table(7, living(&keys)).await;
        owner.confirm_table();
    };

    let (confirmation, ()) = timeout(WAIT, join(unit.confirm_branch_tables(&stop), answers))
        .await
        .expect("the owner is asked, for it sends nothing by itself");

    let TablesConfirmation::Confirmed(confirmed) = confirmation else {
        panic!("nothing ends the statement or its unit, but {confirmation:?}");
    };
    assert_eq!(
        following.covered_by(Some(confirmed)).await,
        Some(keys.to_vec())
    );
}

/// The table of a node that was out of reach lacks a branch that began meanwhile. A unit that
/// restores this branch there knows that it has it only once it is restored, and has the owner asked
/// about the table then. So a statement asks the owner only after that, and its question brings the
/// answer that everybody else on the node waits for as well.
#[nervix_primitives::test]
async fn a_statement_leaves_out_no_restored_branch_that_its_nodes_table_lacks() {
    let keys = two_branches();
    let (following, own) = FollowingUnit::knowing(&keys[..1]).await;
    let supervisor = &following.played.supervisor;
    supervisor.restore.send_replace(UnitRestore::Pending);
    let stop = CancellationToken::new();
    let mut confirming = pin!(following.played.unit.confirm_branch_tables(&stop));
    assert!(poll!(confirming.as_mut()).is_pending());
    assert!(
        !following.owner.was_asked_about_its_table(),
        "the unit has yet to restore its branches"
    );

    let restored = supervisor.runtime.followed_partition_tables(
        &supervisor.domain,
        &named("test_branch"),
        Unit::SINGLE,
        None,
    );
    assert!(!restored.own.is_empty(), "another node owns the partition");
    supervisor.restore.send_replace(UnitRestore::Finished);
    assert!(poll!(confirming.as_mut()).is_pending());
    assert!(!following.lists(Unit::SINGLE), "the table lacks a branch");

    own.receive_complete_table(7, living(&keys)).await;
    let confirmation = timeout(WAIT, confirming)
        .await
        .expect("the owner's complete table answers the statement");
    let TablesConfirmation::Confirmed(confirmed) = confirmation else {
        panic!("nothing ends the statement or its unit, but {confirmation:?}");
    };
    assert!(following.lists(Unit::SINGLE));
    assert_eq!(
        following.covered_by(Some(confirmed)).await,
        Some(keys.to_vec())
    );
}

/// The change of the count ends while a statement goes through the unit. Every branch is in its own
/// partition by then, and the former partitions' services leave the node. What their owners
/// confirmed counts no longer, and the word of the own partition's owner suffices.
#[nervix_primitives::test]
async fn once_the_change_is_over_the_units_own_table_suffices() {
    let keys = two_branches();
    let (following, change) = FollowingUnit::in_change(direct, &keys[..1], &keys[1..]).await;
    let confirmed = following.confirm_beside(std::future::ready(())).await;
    assert_eq!(
        following.covered_by(Some(confirmed)).await,
        Some(keys.to_vec())
    );

    change.own.receive_complete_table(7, living(&keys)).await;
    for partition in change.partitions() {
        partition.leave_transition();
    }
    assert_eq!(following.covered_by(Some(confirmed)).await, None);
    let asked_before = following.owner.times_asked_about_its_table();

    let confirmed = following.confirm_beside(std::future::ready(())).await;
    assert_eq!(confirmed.partitions, ConfirmedPartitions::Own);
    assert_eq!(
        following.owner.times_asked_about_its_table(),
        asked_before + 1
    );
    assert_eq!(
        following.covered_by(Some(confirmed)).await,
        Some(keys.to_vec())
    );
}
