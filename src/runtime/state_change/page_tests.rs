//! Layer: test harness.
//! - **Owns.** Which branches a page covers, that the pages of a unit cover each branch once in
//!   key order while keys move between partitions too, and what a page reports when it ends whole,
//!   called off, or with its unit's task.
//! - **Depends on.** Published branch tables, the key order, a unit's published holdings and the
//!   report's vocabulary.
//! - **Must not know.** What state a branch keeps or how it is changed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::ops::Bound;

use meticulous::ResultExt as _;
use nervix_interconnect::BranchTableEntryWire;
use nervix_models::{
    FieldName, ParseAsType, PartitionEpochNumber, ResolvedParametrizerPartitions, SchemaField,
};
use nonzero_ext::nonzero;

use super::*;
use crate::{
    runtime::{
        RelayPartitioning,
        parametrizer_partition::test_table_view,
        partition_claims::KeyPartitionTarget,
        partition_holdings::MisplacedKey,
        test_fixtures::{holder_start, named, string_branch_key},
    },
    runtime_schema::RuntimeValue,
};

const UNIT: Unit = Unit::partition(3);

/// Every branch of a unit.
fn all() -> KeyRange {
    KeyRange {
        after: None,
        through: None,
    }
}

fn tenant_order() -> BranchKeyOrder {
    BranchKeyOrder::of(&[SchemaField {
        name: FieldName::parse("tenant").assured("valid field name"),
        ty: ParseAsType::String,
        optional: false,
        sensitive: false,
    }])
}

fn key(number: u32) -> BranchKey {
    string_branch_key("tenant", &number.to_string()).assured("the fixture's key has a field")
}

fn pos(order: &BranchKeyOrder, branch: &BranchKey) -> BranchKeyPosition {
    order
        .position(branch)
        .assured("the test key matches the test order")
}

fn table(branches: u32) -> BranchTableView {
    test_table_view(
        named("node-1"),
        1,
        (0..branches).map(|number| (key(number), 1)),
    )
}

/// A page of the only partition table a unit has outside a transition.
async fn page_of(table: &BranchTableView, range: &KeyRange) -> ChangePage {
    let tables = UnitTables {
        tables: vec![StdArc::new(table.clone())],
        moving: None,
    };
    ChangePage::of_tables(&tables, range, None).await
}

/// The branches that follow `after`.
fn behind(after: Option<BranchKeyPosition>) -> KeyRange {
    KeyRange {
        after,
        through: None,
    }
}

/// The keys of `count` branches in the key order a page covers them.
fn in_order(count: u32) -> Vec<BranchKey> {
    let order = tenant_order();
    let mut keys = (0..count).map(key).collect::<Vec<_>>();
    keys.sort_by_key(|branch| pos(&order, branch));
    keys
}

fn keys_of(page: &ChangePage) -> Vec<BranchKey> {
    page.open()
        .map(|position| {
            page.key(position)
                .clone()
                .assured("a partition's branch has a key")
        })
        .collect()
}

fn exact_seek(branch: &BranchKey) -> StateTableSeek {
    let value = branch
        .field_value("tenant")
        .assured("the fixture key has a tenant field");
    StateTableSeek {
        fixed: vec![value.clone()],
        lower: Bound::Unbounded,
        upper: Bound::Unbounded,
    }
}

#[nervix_primitives::test]
async fn the_pages_of_a_unit_cover_each_branch_once_in_key_order() {
    let branches = u32::try_from(BRANCHES_PER_PAGE)
        .assured("a page's branches fit a u32")
        .checked_mul(2)
        .and_then(|pages| pages.checked_add(3))
        .assured("two pages and three branches fit a u32");
    let table = table(branches);
    let mut covered = Vec::new();
    let mut sizes = Vec::new();
    let mut after = None;
    loop {
        let mut page = page_of(&table, &behind(after)).await;
        let keys = keys_of(&page);
        sizes.push(keys.len());
        covered.extend(keys);
        for position in page.open().collect::<Vec<_>>() {
            page.changed(position, 1);
        }
        match page.finish(UNIT, &unvisited(), None).next {
            NextPage::After(position) => after = Some(position),
            NextPage::Finished => break,
            other => panic!("a whole page goes on or finishes: {other:?}"),
        }
    }
    assert_eq!(sizes, [BRANCHES_PER_PAGE, BRANCHES_PER_PAGE, 3]);
    assert_eq!(covered, in_order(branches));
}

#[nervix_primitives::test]
async fn a_page_that_covers_the_last_branch_says_so() {
    let exactly_one_page = u32::try_from(BRANCHES_PER_PAGE).assured("a page's branches fit a u32");
    let page = page_of(&table(exactly_one_page), &all()).await;
    assert_eq!(page.open().count(), BRANCHES_PER_PAGE);
    assert_eq!(
        page.finish(UNIT, &unvisited(), None).next,
        NextPage::Finished
    );

    let empty = page_of(&table(0), &all()).await;
    assert_eq!(
        empty.finish(UNIT, &unvisited(), None),
        ChangedPage {
            counts: StateChangeCounts::default(),
            failed: FailedBranchChanges::default(),
            next: NextPage::Finished,
        }
    );
}

/// What a page knows when no unit held a key of its range outside its partition.
fn unvisited() -> RangeVisits {
    RangeVisits::default()
}

/// Five branches in key order: the first lost two rows, the second had no state, the third failed,
/// the fourth never ended and the fifth lost one row.
async fn five_branches() -> (ChangePage, Vec<BranchKey>) {
    let mut page = page_of(&table(5), &all()).await;
    page.changed(0, 2);
    page.absent(1);
    page.failed(2, StateChangeFailure::ConditionFailed);
    page.changed(4, 1);
    assert_eq!(page.open().collect::<Vec<_>>(), [3]);
    (page, in_order(5))
}

fn one_failure(branch: BranchKeyFingerprint) -> FailedBranchChanges {
    let mut failed = FailedBranchChanges::default();
    failed.add(FailedBranchChange {
        unit: UNIT,
        branch: Some(branch),
        failure: StateChangeFailure::ConditionFailed,
    });
    failed
}

#[nervix_primitives::test]
async fn a_page_called_off_counts_every_branch_whose_change_ended() {
    let (page, ordered) = five_branches().await;
    assert_eq!(
        page.finish(UNIT, &unvisited(), Some(PageCut::Stopped)),
        ChangedPage {
            counts: StateChangeCounts {
                branches_examined: 4,
                branches_changed: 2,
                rows_changed: 3,
                rows_in_flight: 0,
            },
            failed: one_failure(ordered[2].fingerprint()),
            next: NextPage::Stopped,
        }
    );
}

/// The unit's next task goes on before the branch the page did not reach, so it examines the fifth
/// branch again, which this page therefore only counts as changed.
#[nervix_primitives::test]
async fn a_page_whose_unit_ended_goes_on_before_the_first_branch_it_did_not_reach() {
    let order = tenant_order();
    let (page, ordered) = five_branches().await;
    let changed = page.finish(UNIT, &unvisited(), Some(PageCut::UnitEnded));
    assert_eq!(
        changed,
        ChangedPage {
            counts: StateChangeCounts {
                branches_examined: 3,
                branches_changed: 2,
                rows_changed: 3,
                rows_in_flight: 0,
            },
            failed: one_failure(ordered[2].fingerprint()),
            next: NextPage::UnitEnded {
                after: Some(pos(&order, &ordered[2])),
            },
        }
    );

    let NextPage::UnitEnded { after } = changed.next else {
        panic!("the page ended with its unit");
    };
    let rest = page_of(&table(5), &behind(after)).await;
    assert_eq!(keys_of(&rest), ordered[3..]);
}

#[nervix_primitives::test]
async fn a_unit_that_ended_before_a_page_settled_anything_goes_on_where_the_page_began() {
    let order = tenant_order();
    let positions = in_order(5)
        .iter()
        .map(|branch| pos(&order, branch))
        .collect::<Vec<_>>();
    for after in [None, Some(positions[1].clone())] {
        let page = page_of(&table(5), &behind(after.clone())).await;
        let changed = page.finish(UNIT, &unvisited(), Some(PageCut::UnitEnded));
        assert_eq!(changed.counts, StateChangeCounts::default());
        assert_eq!(
            changed.next,
            NextPage::UnitEnded {
                after: after.clone()
            }
        );

        let unchosen =
            ChangePage::empty(after.clone()).finish(UNIT, &unvisited(), Some(PageCut::UnitEnded));
        assert_eq!(unchosen.next, NextPage::UnitEnded { after });
    }
}

#[test]
fn the_one_execution_of_an_unparametrized_node_is_one_branch_without_a_name() {
    let mut page = ChangePage::of_execution();
    assert_eq!(page.key(0), &None);
    page.failed(0, StateChangeFailure::RowsTooLarge);
    let changed = page.finish(Unit::SINGLE, &unvisited(), None);
    assert_eq!(changed.next, NextPage::Finished);
    assert_eq!(changed.counts.branches_examined, 1);
    assert_eq!(
        changed.failed.shown(),
        [FailedBranchChange {
            unit: Unit::SINGLE,
            branch: None,
            failure: StateChangeFailure::RowsTooLarge,
        }]
    );
}

#[nervix_primitives::test]
async fn a_page_keeps_to_its_range() {
    let order = tenant_order();
    let ordered = in_order(9);
    let at = |index: usize| Some(pos(&order, &ordered[index]));
    let page = page_of(
        &table(9),
        &KeyRange {
            after: at(2),
            through: at(6),
        },
    )
    .await;
    assert_eq!(keys_of(&page), ordered[3..=6]);
    assert_eq!(
        page.finish(UNIT, &unvisited(), None).next,
        NextPage::Finished,
        "the branches behind the range are not this change's to visit"
    );

    let none = page_of(
        &table(9),
        &KeyRange {
            after: at(8),
            through: None,
        },
    )
    .await;
    assert_eq!(keys_of(&none), []);
}

/// The transition of `unit` while a parametrizer goes from two partitions to four.
fn transition(unit: Unit) -> UnitPartitionTransition {
    UnitPartitionTransition {
        parametrizer: named("by_tenant"),
        epoch: PartitionEpochNumber::FIRST,
        current: RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(
            nonzero!(4u16),
        )),
        previous: RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(
            nonzero!(2u16),
        )),
        holding: Default::default(),
        unit,
    }
}

/// A key whose entry moves is listed by its former partition, by its new one, and by both in
/// between. The new partition's unit visits it once however far it came, and leaves the keys that
/// stay in the former partition to that partition's unit.
#[nervix_primitives::test]
async fn a_unit_visits_each_of_its_branches_once_while_their_entries_move() {
    let transition = transition(UNIT);
    let mine = |key: &BranchKey| {
        ResolvedParametrizerPartitions::Direct(nonzero!(4u16)).unit_of(key.partition_seed()) == UNIT
    };
    let mut former = Vec::new();
    let mut own = Vec::new();
    let mut expected = Vec::new();
    for (ordinal, key) in in_order(64).into_iter().enumerate() {
        let is_mine = mine(&key);
        if is_mine {
            expected.push(key.clone());
        }
        // A third of the moving entries has arrived, a third stands in both tables, and a third has
        // not begun to move.
        if is_mine && ordinal % 3 != 0 {
            own.push((key.clone(), 1));
        }
        if !is_mine || ordinal % 3 != 1 {
            former.push((key, 1));
        }
    }
    assert!(expected.len() > 3, "the fixture has keys of every kind");
    let tables = UnitTables {
        tables: vec![
            StdArc::new(test_table_view(named("node-1"), 1, former)),
            StdArc::new(test_table_view(named("node-1"), 1, own)),
        ],
        moving: Some(&transition),
    };
    let page = ChangePage::of_tables(&tables, &all(), None).await;
    assert_eq!(keys_of(&page), expected);

    for key in in_order(64) {
        let seek = exact_seek(&key);
        let named = ChangePage::of_tables(&tables, &all(), Some(&seek)).await;
        let visited = keys_of(&named);
        if mine(&key) {
            assert_eq!(visited, [key]);
        } else {
            assert_eq!(visited, []);
        }
    }
}

/// Entries of two tables that list the same branches are deduplicated as the walk merges them.
#[nervix_primitives::test]
async fn pages_over_two_tables_that_list_the_same_branches_cover_each_once() {
    let branches = u32::try_from(BRANCHES_PER_PAGE)
        .assured("a page's branches fit a u32")
        .checked_add(5)
        .assured("a page and five branches fit a u32");
    let table = StdArc::new(table(branches));
    let tables = UnitTables {
        tables: vec![table.clone(), table],
        moving: None,
    };
    let mut covered = Vec::new();
    let mut after = None;
    loop {
        let mut page = ChangePage::of_tables(&tables, &behind(after), None).await;
        covered.extend(keys_of(&page));
        for position in page.open().collect::<Vec<_>>() {
            page.changed(position, 0);
        }
        match page.finish(UNIT, &unvisited(), None).next {
            NextPage::After(position) => after = Some(position),
            NextPage::Finished => break,
            other => panic!("a whole page goes on or finishes: {other:?}"),
        }
    }
    assert_eq!(covered, in_order(branches));
}

#[nervix_primitives::test]
async fn a_change_that_names_one_branch_visits_it_once_and_no_other() {
    let order = tenant_order();
    let ordered = in_order(5);
    let tables = UnitTables {
        tables: vec![StdArc::new(table(5))],
        moving: None,
    };
    let seek = exact_seek(&ordered[2]);
    let mut page = ChangePage::of_tables(&tables, &all(), Some(&seek)).await;
    assert_eq!(keys_of(&page), ordered[2..=2]);
    page.changed(0, 1);
    let NextPage::UnitEnded { after } = page
        .finish(UNIT, &unvisited(), Some(PageCut::UnitEnded))
        .next
    else {
        panic!("the page ended with its unit");
    };
    assert_eq!(after, Some(pos(&order, &ordered[2])));
    let again = ChangePage::of_tables(&tables, &behind(after), Some(&seek)).await;
    assert_eq!(keys_of(&again), [], "the branch was visited");

    let missing_seek = exact_seek(&key(77));
    let unlisted = ChangePage::of_tables(&tables, &all(), Some(&missing_seek)).await;
    assert_eq!(keys_of(&unlisted), []);
    assert_eq!(
        unlisted.finish(UNIT, &unvisited(), None).next,
        NextPage::Finished
    );
}

fn user_key(tenant: &str, user_id: i64) -> BranchKey {
    BranchKey::from_fields([
        (
            FieldName::parse("tenant").assured("valid field name"),
            RuntimeValue::String(tenant.to_owned()),
        ),
        (
            FieldName::parse("user_id").assured("valid field name"),
            RuntimeValue::I64(user_id),
        ),
    ])
    .assured("two fields form a branch key")
}

fn user_key_order() -> BranchKeyOrder {
    BranchKeyOrder::of(&[
        SchemaField {
            name: FieldName::parse("tenant").assured("valid field name"),
            ty: ParseAsType::String,
            optional: false,
            sensitive: false,
        },
        SchemaField {
            name: FieldName::parse("user_id").assured("valid field name"),
            ty: ParseAsType::I64,
            optional: false,
            sensitive: false,
        },
    ])
}

fn user_table_view(branches: impl IntoIterator<Item = (BranchKey, u64)>) -> BranchTableView {
    BranchTableView::of_ordered_test_table(
        user_key_order(),
        named("node-1"),
        branches
            .into_iter()
            .map(|(key, incarnation)| BranchTableEntryWire {
                key: BranchKey::to_remote_key(&Some(key)),
                incarnation,
                standing: nervix_interconnect::BranchTableStanding::Living,
                wasm: nervix_models::BranchWasmStates::none(),
            })
            .collect(),
    )
}

#[nervix_primitives::test]
async fn a_seek_covers_only_the_prefix_and_range_its_condition_names() {
    let entries = [
        ("beta", 1),
        ("acme", 1),
        ("acme", 2),
        ("acme", 3),
        ("acme", 4),
        ("acme-west", 2),
        ("zeta", 3),
    ]
    .map(|(tenant, user_id)| (user_key(tenant, user_id), 1));
    let view = StdArc::new(user_table_view(entries));
    let tables = UnitTables {
        tables: vec![view],
        moving: None,
    };

    let prefix = StateTableSeek {
        fixed: vec![RuntimeValue::String("acme".to_owned())],
        lower: Bound::Unbounded,
        upper: Bound::Unbounded,
    };
    let page = ChangePage::of_tables(&tables, &all(), Some(&prefix)).await;
    assert_eq!(
        keys_of(&page),
        [1, 2, 3, 4].map(|user| user_key("acme", user))
    );

    let within = StateTableSeek {
        fixed: vec![RuntimeValue::String("acme".to_owned())],
        lower: Bound::Included(RuntimeValue::I64(2)),
        upper: Bound::Excluded(RuntimeValue::I64(4)),
    };
    let page = ChangePage::of_tables(&tables, &all(), Some(&within)).await;
    assert_eq!(keys_of(&page), [2, 3].map(|user| user_key("acme", user)));

    // The same seek restricts misplaced holdings too.
    let order = user_key_order();
    let held = holdings([
        user_key("beta", 2),
        user_key("acme", 1),
        user_key("acme", 2),
        user_key("acme", 3),
        user_key("acme", 4),
    ]);
    let page = ChangePage::of_holdings(&held, &order, None, Some(&within)).await;
    assert_eq!(keys_of(&page), [2, 3].map(|user| user_key("acme", user)));
}

/// The holdings of a unit that holds `keys` for the unit of partition 1.
fn holdings(keys: impl IntoIterator<Item = BranchKey>) -> UnitHoldings {
    UnitHoldings {
        parametrizer: named("by_tenant"),
        epoch: PartitionEpochNumber::FIRST,
        start: holder_start(4),
        misplaced: keys
            .into_iter()
            .map(|key| {
                let misplaced = MisplacedKey {
                    key: key.clone(),
                    incarnation: None,
                    standing: nervix_models::InheritedCopyStanding::Retained,
                    target: KeyPartitionTarget::Known(Unit::partition(1)),
                    status: crate::runtime::partition_holdings::HoldingStatus::Present,
                };
                (key.fingerprint(), misplaced)
            })
            .collect(),
        claimed: 0,
        claiming: 0,
        waiting: 0,
        revision: 0,
    }
}

fn visited(order: &BranchKeyOrder, key: &BranchKey, visit: KeyVisit) -> VisitedKey {
    VisitedKey {
        position: pos(order, key),
        fingerprint: key.fingerprint(),
        visit,
    }
}

/// A unit that held three branches changed its copies and counted them, but it had given the
/// branches away before and started anew since, so their new unit changes them too. The rows are
/// the same ones and count once. A failure of the new unit still shows, because its rows stay.
#[nervix_primitives::test]
async fn a_branch_a_former_holder_counted_counts_no_second_time() {
    let order = tenant_order();
    let ordered = in_order(5);
    let visits = RangeVisits::of(&[HolderVisit {
        holder: Unit::partition(1),
        start: holder_start(4),
        keys: vec![
            visited(&order, &ordered[0], KeyVisit::Settled),
            visited(&order, &ordered[2], KeyVisit::Settled),
            visited(&order, &ordered[3], KeyVisit::Left),
            visited(&order, &ordered[4], KeyVisit::Settled),
        ],
    }]);
    let (page, ordered) = five_branches().await;
    let changed = page.finish(UNIT, &visits, Some(PageCut::Stopped));
    assert_eq!(
        changed.counts,
        StateChangeCounts {
            branches_examined: 1,
            branches_changed: 0,
            rows_changed: 0,
            rows_in_flight: 0,
        },
        "only the branch without state was not counted before"
    );
    assert_eq!(changed.failed, one_failure(ordered[2].fingerprint()));

    let mut page = page_of(&table(5), &all()).await;
    for position in page.open().collect::<Vec<_>>() {
        page.changed(position, 1);
    }
    assert_eq!(
        page.finish(UNIT, &visits, None).counts,
        StateChangeCounts {
            branches_examined: 2,
            branches_changed: 2,
            rows_changed: 2,
            rows_in_flight: 0,
        },
        "a branch its holder left alone counts here like any other"
    );
}

/// The unit that was visited first had rows of its own for the branch, so the ones here are others.
#[nervix_primitives::test]
async fn a_branch_with_rows_of_the_units_own_counts_though_another_unit_counted_it() {
    let order = tenant_order();
    let ordered = in_order(5);
    let visits = RangeVisits::of(&[HolderVisit {
        holder: Unit::partition(1),
        start: holder_start(4),
        keys: vec![
            visited(&order, &ordered[0], KeyVisit::Settled),
            visited(&order, &ordered[1], KeyVisit::Settled),
        ],
    }]);
    let mut page = page_of(&table(5), &all()).await;
    page.has_own_rows(1);
    page.changed(0, 3);
    page.changed(1, 2);
    for position in page.open().collect::<Vec<_>>() {
        page.elsewhere(position);
    }
    assert_eq!(
        page.finish(UNIT, &visits, None).counts,
        StateChangeCounts {
            branches_examined: 1,
            branches_changed: 1,
            rows_changed: 2,
            rows_in_flight: 0,
        }
    );
}

#[nervix_primitives::test]
async fn the_pages_of_held_keys_cover_each_key_once_and_say_which_was_the_last() {
    let order = tenant_order();
    let count = u32::try_from(BRANCHES_PER_PAGE)
        .assured("a page's branches fit a u32")
        .checked_add(2)
        .assured("a page and two branches fit a u32");
    let held = holdings((0..count).map(key));
    let ordered = in_order(count);
    let mut covered = Vec::new();
    let mut after = None;
    let mut pages = 0;
    loop {
        let mut page = ChangePage::of_holdings(&held, &order, after.as_ref(), None).await;
        pages += 1;
        covered.extend(keys_of(&page));
        for position in page.open().collect::<Vec<_>>() {
            page.changed(position, 1);
        }
        match page.finish_visit(UNIT, held.start, None).next {
            NextVisit::Visited { visit, through } => {
                assert_eq!(visit.holder, UNIT);
                assert_eq!(visit.start, held.start);
                match through {
                    Some(through) => after = Some(through),
                    None => break,
                }
            }
            other => panic!("a page with keys visits them: {other:?}"),
        }
    }
    assert!(
        pages >= 2,
        "more than a page of keys takes at least two pages"
    );
    assert_eq!(covered, ordered);
    let last_pos = pos(&order, &ordered[ordered.len() - 1]);
    let nothing = ChangePage::of_holdings(&held, &order, Some(&last_pos), None).await;
    assert_eq!(
        nothing.finish_visit(UNIT, held.start, None),
        VisitedPage::unvisited(NextVisit::Finished)
    );
}

#[nervix_primitives::test]
async fn a_visit_splits_long_keys_within_its_byte_bound() {
    let order = tenant_order();
    let long_keys = (0..40_u32)
        .map(|index| {
            let text = format!("{index:02}-{}", "x".repeat(2048));
            string_branch_key("tenant", &text).assured("a long tenant forms a branch key")
        })
        .collect::<Vec<_>>();
    let held = holdings(long_keys.clone());
    let mut covered = Vec::new();
    let mut after = None;
    let mut pages = 0;
    loop {
        let mut page = ChangePage::of_holdings(&held, &order, after.as_ref(), None).await;
        pages += 1;
        covered.extend(keys_of(&page));
        for position in page.open().collect::<Vec<_>>() {
            page.changed(position, 1);
        }
        match page.finish_visit(UNIT, held.start, None).next {
            NextVisit::Visited { visit, through } => {
                let mut total = 0usize;
                for item in &visit.keys {
                    total += item.budget_bytes();
                }
                if let Some(end) = &through {
                    total += end.as_bytes().len();
                }
                assert!(
                    total <= VISITED_BYTES_MAX,
                    "a page of long keys stays within the exchange byte bound: {total}"
                );
                match through {
                    Some(through) => after = Some(through),
                    None => break,
                }
            }
            other => panic!("a page with keys visits them: {other:?}"),
        }
    }
    assert!(pages > 1, "40 2KiB keys exceed one visit byte bound");
    assert_eq!(covered, long_keys);
}

#[nervix_primitives::test]
async fn a_visit_tells_which_keys_it_settled_and_which_had_left() {
    let order = tenant_order();
    let ordered = in_order(4);
    let held = holdings(ordered.clone());
    let mut page = ChangePage::of_holdings(&held, &order, None, None).await;
    page.changed(0, 2);
    page.elsewhere(1);
    page.failed(2, StateChangeFailure::ConditionFailed);
    page.absent(3);
    assert_eq!(
        page.finish_visit(UNIT, held.start, None),
        VisitedPage {
            counts: StateChangeCounts {
                branches_examined: 3,
                branches_changed: 1,
                rows_changed: 2,
                rows_in_flight: 0,
            },
            failed: one_failure(ordered[2].fingerprint()),
            next: NextVisit::Visited {
                visit: HolderVisit {
                    holder: UNIT,
                    start: held.start,
                    keys: vec![
                        visited(&order, &ordered[0], KeyVisit::Settled),
                        visited(&order, &ordered[1], KeyVisit::Left),
                        visited(&order, &ordered[2], KeyVisit::Settled),
                        visited(&order, &ordered[3], KeyVisit::Settled),
                    ],
                },
                through: None,
            },
        }
    );
}

/// The units these keys move to have to learn of the visit, so it is told even though the unit's
/// task ended; the keys the page did not reach are visited again.
#[nervix_primitives::test]
async fn a_visit_whose_unit_ended_tells_what_it_reached() {
    let order = tenant_order();
    let ordered = in_order(4);
    let held = holdings(ordered.clone());
    let mut page = ChangePage::of_holdings(&held, &order, None, None).await;
    page.changed(0, 1);
    page.elsewhere(1);
    page.changed(3, 1);
    let visit = page.finish_visit(UNIT, held.start, Some(PageCut::UnitEnded));
    assert_eq!(visit.counts.branches_examined, 1);
    assert_eq!(visit.counts.rows_changed, 2);
    assert_eq!(
        visit.next,
        NextVisit::Visited {
            visit: HolderVisit {
                holder: UNIT,
                start: held.start,
                keys: vec![
                    visited(&order, &ordered[0], KeyVisit::Settled),
                    visited(&order, &ordered[1], KeyVisit::Left),
                ],
            },
            through: Some(pos(&order, &ordered[1])),
        }
    );

    for (cut, next) in [
        (PageCut::UnitEnded, NextVisit::UnitEnded),
        (PageCut::Stopped, NextVisit::Stopped),
    ] {
        let unvisited = ChangePage::of_holdings(&held, &order, None, None).await;
        assert_eq!(
            unvisited.finish_visit(UNIT, held.start, Some(cut)),
            VisitedPage::unvisited(next)
        );
    }
}

#[nervix_primitives::test]
async fn a_visit_that_names_one_branch_finds_it_only_while_the_unit_holds_it() {
    let order = tenant_order();
    let ordered = in_order(3);
    let held = holdings(ordered[..2].to_vec());
    let position = pos(&order, &ordered[1]);
    let seek_one = exact_seek(&ordered[1]);
    let seek_two = exact_seek(&ordered[2]);
    assert_eq!(
        keys_of(&ChangePage::of_holdings(&held, &order, None, Some(&seek_one)).await),
        ordered[1..=1]
    );
    assert_eq!(
        keys_of(&ChangePage::of_holdings(&held, &order, Some(&position), Some(&seek_one)).await),
        []
    );
    assert_eq!(
        keys_of(&ChangePage::of_holdings(&held, &order, None, Some(&seek_two)).await),
        []
    );
}

#[cfg(not(any(feature = "shuttle", feature = "turmoil", feature = "loom")))]
mod bolero_properties {
    use std::collections::BTreeSet;

    use nervix_arbitrary::Entropy;
    use nervix_primitives::runtime::Builder;

    use super::*;

    const TENANTS: [&str; 4] = ["acme", "acme-west", "beta", "zeta"];

    fn drawn_seek(entropy: &mut Entropy<'_>) -> StateTableSeek {
        match entropy.byte() % 5 {
            0 => StateTableSeek {
                fixed: Vec::new(),
                lower: Bound::Unbounded,
                upper: Bound::Unbounded,
            },
            1 => {
                let tenant = TENANTS[usize::from(entropy.byte()) % TENANTS.len()];
                StateTableSeek {
                    fixed: vec![RuntimeValue::String(tenant.to_owned())],
                    lower: Bound::Unbounded,
                    upper: Bound::Unbounded,
                }
            }
            2 => {
                let tenant = TENANTS[usize::from(entropy.byte()) % TENANTS.len()];
                let low = i64::from(entropy.byte() % 10);
                let high = i64::from(entropy.byte() % 10);
                let lower = match entropy.byte() % 3 {
                    0 => Bound::Unbounded,
                    1 => Bound::Included(RuntimeValue::I64(low)),
                    _ => Bound::Excluded(RuntimeValue::I64(low)),
                };
                let upper = match entropy.byte() % 3 {
                    0 => Bound::Unbounded,
                    1 => Bound::Included(RuntimeValue::I64(high)),
                    _ => Bound::Excluded(RuntimeValue::I64(high)),
                };
                StateTableSeek {
                    fixed: vec![RuntimeValue::String(tenant.to_owned())],
                    lower,
                    upper,
                }
            }
            3 => {
                let tenant = TENANTS[usize::from(entropy.byte()) % TENANTS.len()];
                let user_id = i64::from(entropy.byte() % 10);
                StateTableSeek {
                    fixed: vec![
                        RuntimeValue::String(tenant.to_owned()),
                        RuntimeValue::I64(user_id),
                    ],
                    lower: Bound::Unbounded,
                    upper: Bound::Unbounded,
                }
            }
            _ => {
                let low = TENANTS[usize::from(entropy.byte()) % TENANTS.len()];
                let high = TENANTS[usize::from(entropy.byte()) % TENANTS.len()];
                StateTableSeek {
                    fixed: Vec::new(),
                    lower: Bound::Included(RuntimeValue::String(low.to_owned())),
                    upper: Bound::Excluded(RuntimeValue::String(high.to_owned())),
                }
            }
        }
    }

    fn matches_seek(seek: &StateTableSeek, tenant: &str, user_id: i64) -> bool {
        match seek.fixed.as_slice() {
            [] => {
                let low_ok = match &seek.lower {
                    Bound::Unbounded => true,
                    Bound::Included(RuntimeValue::String(low)) => tenant >= low.as_str(),
                    Bound::Excluded(RuntimeValue::String(low)) => tenant > low.as_str(),
                    _ => false,
                };
                let high_ok = match &seek.upper {
                    Bound::Unbounded => true,
                    Bound::Included(RuntimeValue::String(high)) => tenant <= high.as_str(),
                    Bound::Excluded(RuntimeValue::String(high)) => tenant < high.as_str(),
                    _ => false,
                };
                low_ok && high_ok
            }
            [RuntimeValue::String(fixed_tenant)] => {
                if tenant != fixed_tenant.as_str() {
                    return false;
                }
                let low_ok = match &seek.lower {
                    Bound::Unbounded => true,
                    Bound::Included(RuntimeValue::I64(low)) => user_id >= *low,
                    Bound::Excluded(RuntimeValue::I64(low)) => user_id > *low,
                    _ => false,
                };
                let high_ok = match &seek.upper {
                    Bound::Unbounded => true,
                    Bound::Included(RuntimeValue::I64(high)) => user_id <= *high,
                    Bound::Excluded(RuntimeValue::I64(high)) => user_id < *high,
                    _ => false,
                };
                low_ok && high_ok
            }
            [
                RuntimeValue::String(fixed_tenant),
                RuntimeValue::I64(fixed_user),
            ] => tenant == fixed_tenant.as_str() && user_id == *fixed_user,
            _ => false,
        }
    }

    /// What the tables on a unit's node tell of a key that moves to the unit's partition.
    #[derive(Clone, Copy)]
    enum Told {
        /// The former partition's table names it.
        ByFormer,
        /// Both tables name it.
        ByBoth,
        /// No table names it. The former partition's notes that it left, and the node has yet to
        /// hear where it went.
        Left,
        /// The unit's own table names it, and the former partition's notes that it left.
        LeftAndByOwn,
        /// The unit's own table names it.
        ByOwn,
    }

    impl Told {
        const ALL: [Self; 5] = [
            Self::ByFormer,
            Self::ByBoth,
            Self::Left,
            Self::LeftAndByOwn,
            Self::ByOwn,
        ];

        /// What the tables tell of a key that the change places in another unit.
        const OF_OTHERS: [Self; 2] = [Self::ByFormer, Self::Left];

        fn former_names_it(self) -> bool {
            matches!(self, Self::ByFormer | Self::ByBoth)
        }

        fn former_notes_that_it_left(self) -> bool {
            matches!(self, Self::Left | Self::LeftAndByOwn)
        }

        fn own_names_it(self) -> bool {
            matches!(self, Self::ByBoth | Self::LeftAndByOwn | Self::ByOwn)
        }

        /// What they tell once the node has its next news of the key.
        fn after_news(self, entropy: &mut Entropy<'_>) -> Self {
            match self {
                Self::ByFormer if entropy.flag() => Self::ByBoth,
                Self::ByFormer => Self::Left,
                Self::ByBoth | Self::Left => Self::LeftAndByOwn,
                Self::LeftAndByOwn | Self::ByOwn => Self::ByOwn,
            }
        }
    }

    /// Walks pages of a unit across a partition transition while keys move from the former
    /// partition's table into the unit's own table between pages, and checks the result against a
    /// reference model. The node can hear that a key left the former partition before it hears that
    /// the unit's own has it.
    #[test]
    fn bolero_pages_cover_every_selected_branch_in_key_order_while_keys_move() {
        let runtime = Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("ordinary fixture runtime");
        let order = user_key_order();
        let transition = transition(UNIT);
        let mine = |branch: &BranchKey| !transition.misplaces(&Some(branch.clone()));

        bolero::check!()
            .with_iterations(256)
            .with_max_len(256)
            .for_each(|bytes: &[u8]| {
                let mut entropy = Entropy::new(bytes);
                let seek = drawn_seek(&mut entropy);
                let mut pairs = BTreeSet::new();
                for _ in 0..entropy.count(24) {
                    let tenant = TENANTS[usize::from(entropy.byte()) % TENANTS.len()];
                    let user_id = i64::from(entropy.byte() % 10);
                    pairs.insert((tenant, user_id));
                }

                let mut stage: Vec<((&str, i64), BranchKey, Told)> = pairs
                    .into_iter()
                    .map(|(tenant, user_id)| {
                        let branch = user_key(tenant, user_id);
                        let told = if mine(&branch) {
                            Told::ALL[usize::from(entropy.byte()) % Told::ALL.len()]
                        } else {
                            Told::OF_OTHERS[usize::from(entropy.flag())]
                        };
                        ((tenant, user_id), branch, told)
                    })
                    .collect();

                let expected: Vec<BranchKey> = stage
                    .iter()
                    .filter(|((tenant, user_id), branch, _)| {
                        mine(branch) && matches_seek(&seek, tenant, *user_id)
                    })
                    .map(|(_, branch, _)| branch.clone())
                    .collect();

                runtime.block_on(async {
                    let mut covered = Vec::new();
                    let mut after: Option<BranchKeyPosition> = None;
                    for _ in 0..64 {
                        let mut former = Vec::new();
                        let mut left = Vec::new();
                        let mut own = Vec::new();
                        for (_, branch, told) in &stage {
                            if told.former_names_it() {
                                former.push((branch.clone(), 1));
                            }
                            if told.former_notes_that_it_left() {
                                left.push((branch.clone(), 1));
                            }
                            if told.own_names_it() {
                                own.push((branch.clone(), 1));
                            }
                        }
                        let former = user_table_view(former).noting_that_left(&transition, left);
                        let tables = UnitTables {
                            tables: vec![StdArc::new(former), StdArc::new(user_table_view(own))],
                            moving: Some(&transition),
                        };
                        let range = KeyRange {
                            after: after.clone(),
                            through: None,
                        };
                        let mut page = ChangePage::of_tables(&tables, &range, Some(&seek)).await;
                        let page_keys = keys_of(&page);
                        // Cut the page early on some iterations to exercise multi-page continuation
                        // while the node hears more of the moving keys between pages.
                        let cut = if page_keys.len() > 1 && entropy.flag() {
                            let settled = 1 + (usize::from(entropy.byte()) % (page_keys.len() - 1));
                            for position in 0..settled {
                                page.changed(position, 1);
                            }
                            covered.extend(page_keys[..settled].iter().cloned());
                            Some(PageCut::UnitEnded)
                        } else {
                            for position in 0..page_keys.len() {
                                page.changed(position, 1);
                            }
                            covered.extend(page_keys);
                            None
                        };
                        let changed = page.finish(UNIT, &unvisited(), cut);

                        // The node has news of some moving keys between two pages.
                        for (_, branch, told) in &mut stage {
                            if mine(branch) && entropy.flag() {
                                *told = told.after_news(&mut entropy);
                            }
                        }

                        match changed.next {
                            NextPage::After(next) | NextPage::UnitEnded { after: Some(next) } => {
                                if let Some(prev) = &after {
                                    assert!(next > *prev, "cursor advances strictly in key order");
                                }
                                after = Some(next);
                            }
                            NextPage::UnitEnded { after: None } => {}
                            NextPage::Finished => break,
                            other @ (NextPage::Unconfirmed | NextPage::Stopped) => {
                                panic!("a page made from its tables goes on or finishes: {other:?}")
                            }
                        }
                    }
                    assert_eq!(covered, expected);

                    // Also verify misplaced holdings against the same reference model.
                    let held = holdings(stage.iter().map(|(_, branch, _)| branch.clone()));
                    let expected_held: Vec<BranchKey> = stage
                        .iter()
                        .filter(|((tenant, user_id), _, _)| matches_seek(&seek, tenant, *user_id))
                        .map(|(_, branch, _)| branch.clone())
                        .collect();
                    let mut held_covered = Vec::new();
                    let mut held_after: Option<BranchKeyPosition> = None;
                    for _ in 0..64 {
                        let mut page = ChangePage::of_holdings(
                            &held,
                            &order,
                            held_after.as_ref(),
                            Some(&seek),
                        )
                        .await;
                        let page_keys = keys_of(&page);
                        for position in 0..page_keys.len() {
                            page.changed(position, 1);
                        }
                        held_covered.extend(page_keys);
                        match page.finish_visit(UNIT, held.start, None).next {
                            NextVisit::Visited {
                                through: Some(next),
                                ..
                            } => held_after = Some(next),
                            NextVisit::Visited { through: None, .. } | NextVisit::Finished => break,
                            other => panic!("unexpected visit end: {other:?}"),
                        }
                    }
                    assert_eq!(held_covered, expected_held);
                });
            });
    }
}
