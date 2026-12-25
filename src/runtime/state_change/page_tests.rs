//! Layer: test harness.
//! - **Owns.** Which branches a page covers, that the pages of a unit cover each branch once while
//!   keys move between partitions too, and what a page reports when it ends whole, called off, or
//!   with its unit's task.
//! - **Depends on.** Published branch tables, a unit's published holdings and the report's
//!   vocabulary.
//! - **Must not know.** What state a branch keeps or how it is changed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{PartitionEpochNumber, ResolvedParametrizerPartitions};
use nonzero_ext::nonzero;

use super::*;
use crate::runtime::{
    RelayPartitioning,
    parametrizer_partition::test_table_view,
    partition_claims::KeyPartitionTarget,
    partition_holdings::{MisplacedHold, MisplacedKey},
    test_fixtures::{holder_start, named, u32_branch_key},
};

const UNIT: Unit = Unit::partition(3);

/// Every branch of a unit.
const ALL: KeyRange = KeyRange {
    after: None,
    through: None,
};

fn key(number: u32) -> BranchKey {
    u32_branch_key("tenant", number).assured("the fixture's key has a field")
}

fn table(branches: u32) -> BranchTableView {
    test_table_view(
        named("node-1"),
        1,
        (0..branches).map(|number| (key(number), 1)),
    )
}

/// A page of the only partition table a unit has outside a transition.
async fn page_of(table: &BranchTableView, range: KeyRange) -> ChangePage {
    let tables = UnitTables {
        tables: vec![StdArc::new(table.clone())],
        moving: None,
    };
    ChangePage::of_tables(&tables, range, None).await
}

/// The branches that follow `after`.
fn behind(after: Option<BranchKeyFingerprint>) -> KeyRange {
    KeyRange {
        after,
        through: None,
    }
}

/// The keys of `count` branches in the order a page covers them.
fn in_order(count: u32) -> Vec<BranchKey> {
    let mut keys = (0..count).map(key).collect::<Vec<_>>();
    keys.sort_by_key(BranchKey::fingerprint);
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

#[nervix_primitives::test]
async fn the_pages_of_a_unit_cover_each_branch_once_in_fingerprint_order() {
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
        let mut page = page_of(&table, behind(after)).await;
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
    let page = page_of(&table(exactly_one_page), ALL).await;
    assert_eq!(page.open().count(), BRANCHES_PER_PAGE);
    assert_eq!(
        page.finish(UNIT, &unvisited(), None).next,
        NextPage::Finished
    );

    let empty = page_of(&table(0), ALL).await;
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

/// Five branches in fingerprint order: the first lost two rows, the second had no state, the third
/// failed, the fourth never ended and the fifth lost one row.
async fn five_branches() -> (ChangePage, Vec<BranchKeyFingerprint>) {
    let mut page = page_of(&table(5), ALL).await;
    page.changed(0, 2);
    page.absent(1);
    page.failed(2, StateChangeFailure::ConditionFailed);
    page.changed(4, 1);
    assert_eq!(page.open().collect::<Vec<_>>(), [3]);
    let fingerprints = in_order(5).iter().map(BranchKey::fingerprint).collect();
    (page, fingerprints)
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
    let (page, fingerprints) = five_branches().await;
    assert_eq!(
        page.finish(UNIT, &unvisited(), Some(PageCut::Stopped)),
        ChangedPage {
            counts: StateChangeCounts {
                branches_examined: 4,
                branches_changed: 2,
                rows_changed: 3,
                rows_in_flight: 0,
            },
            failed: one_failure(fingerprints[2]),
            next: NextPage::Stopped,
        }
    );
}

/// The unit's next task goes on before the branch the page did not reach, so it examines the fifth
/// branch again, which this page therefore only counts as changed.
#[nervix_primitives::test]
async fn a_page_whose_unit_ended_goes_on_before_the_first_branch_it_did_not_reach() {
    let (page, fingerprints) = five_branches().await;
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
            failed: one_failure(fingerprints[2]),
            next: NextPage::UnitEnded {
                after: Some(fingerprints[2]),
            },
        }
    );

    let NextPage::UnitEnded { after } = changed.next else {
        panic!("the page ended with its unit");
    };
    let rest = page_of(&table(5), behind(after)).await;
    assert_eq!(keys_of(&rest), in_order(5)[3..]);
}

#[nervix_primitives::test]
async fn a_unit_that_ended_before_a_page_settled_anything_goes_on_where_the_page_began() {
    let fingerprints = in_order(5)
        .iter()
        .map(BranchKey::fingerprint)
        .collect::<Vec<_>>();
    for after in [None, Some(fingerprints[1])] {
        let page = page_of(&table(5), behind(after)).await;
        let changed = page.finish(UNIT, &unvisited(), Some(PageCut::UnitEnded));
        assert_eq!(changed.counts, StateChangeCounts::default());
        assert_eq!(changed.next, NextPage::UnitEnded { after });

        let unchosen =
            ChangePage::empty(after).finish(UNIT, &unvisited(), Some(PageCut::UnitEnded));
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
    let ordered = in_order(9);
    let fingerprint = |position: usize| Some(ordered[position].fingerprint());
    let page = page_of(
        &table(9),
        KeyRange {
            after: fingerprint(2),
            through: fingerprint(6),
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
        KeyRange {
            after: fingerprint(8),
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
    let page = ChangePage::of_tables(&tables, ALL, None).await;
    assert_eq!(keys_of(&page), expected);

    for key in in_order(64) {
        let named = ChangePage::of_tables(&tables, ALL, Some(&key)).await;
        let visited = keys_of(&named);
        if mine(&key) {
            assert_eq!(visited, [key]);
        } else {
            assert_eq!(visited, []);
        }
    }
}

/// Entries of two tables fill a page in pairs, so the pages of a unit are smaller, and still cover
/// every branch once.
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
        let mut page = ChangePage::of_tables(&tables, behind(after), None).await;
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
    let ordered = in_order(5);
    let tables = UnitTables {
        tables: vec![StdArc::new(table(5))],
        moving: None,
    };
    let mut page = ChangePage::of_tables(&tables, ALL, Some(&ordered[2])).await;
    assert_eq!(keys_of(&page), ordered[2..=2]);
    page.changed(0, 1);
    let NextPage::UnitEnded { after } = page
        .finish(UNIT, &unvisited(), Some(PageCut::UnitEnded))
        .next
    else {
        panic!("the page ended with its unit");
    };
    assert_eq!(after, Some(ordered[2].fingerprint()));
    let again = ChangePage::of_tables(&tables, behind(after), Some(&ordered[2])).await;
    assert_eq!(keys_of(&again), [], "the branch was visited");

    let unlisted = ChangePage::of_tables(&tables, ALL, Some(&key(77))).await;
    assert_eq!(keys_of(&unlisted), []);
    assert_eq!(
        unlisted.finish(UNIT, &unvisited(), None).next,
        NextPage::Finished
    );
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
                    target: KeyPartitionTarget::Known(Unit::partition(1)),
                    hold: MisplacedHold::Kept,
                };
                (key.fingerprint(), misplaced)
            })
            .collect(),
        claimed: 0,
        claiming: 0,
        waiting: 0,
        released: 0,
        moves: 0,
        revision: 0,
    }
}

fn visited(key: &BranchKey, visit: KeyVisit) -> VisitedKey {
    VisitedKey {
        fingerprint: key.fingerprint(),
        visit,
    }
}

/// A unit that held three branches changed its copies and counted them, but it had given the
/// branches away before and started anew since, so their new unit changes them too. The rows are
/// the same ones and count once. A failure of the new unit still shows, because its rows stay.
#[nervix_primitives::test]
async fn a_branch_a_former_holder_counted_counts_no_second_time() {
    let ordered = in_order(5);
    let visits = RangeVisits::of(&[HolderVisit {
        holder: Unit::partition(1),
        start: holder_start(4),
        keys: vec![
            visited(&ordered[0], KeyVisit::Settled),
            visited(&ordered[2], KeyVisit::Settled),
            visited(&ordered[3], KeyVisit::Left),
            visited(&ordered[4], KeyVisit::Settled),
        ],
    }]);
    let (page, fingerprints) = five_branches().await;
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
    assert_eq!(changed.failed, one_failure(fingerprints[2]));

    let mut page = page_of(&table(5), ALL).await;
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
    let ordered = in_order(5);
    let visits = RangeVisits::of(&[HolderVisit {
        holder: Unit::partition(1),
        start: holder_start(4),
        keys: vec![
            visited(&ordered[0], KeyVisit::Settled),
            visited(&ordered[1], KeyVisit::Settled),
        ],
    }]);
    let mut page = page_of(&table(5), ALL).await;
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

#[test]
fn the_pages_of_held_keys_cover_each_key_once_and_say_which_was_the_last() {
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
        let mut page = ChangePage::of_holdings(&held, after, None);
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
    assert_eq!(pages, 2);
    assert_eq!(covered, ordered);
    let nothing =
        ChangePage::of_holdings(&held, Some(ordered[ordered.len() - 1].fingerprint()), None);
    assert_eq!(
        nothing.finish_visit(UNIT, held.start, None),
        VisitedPage::unvisited(NextVisit::Finished)
    );
}

#[test]
fn a_visit_tells_which_keys_it_settled_and_which_had_left() {
    let ordered = in_order(4);
    let held = holdings(ordered.clone());
    let mut page = ChangePage::of_holdings(&held, None, None);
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
                        visited(&ordered[0], KeyVisit::Settled),
                        visited(&ordered[1], KeyVisit::Left),
                        visited(&ordered[2], KeyVisit::Settled),
                        visited(&ordered[3], KeyVisit::Settled),
                    ],
                },
                through: None,
            },
        }
    );
}

/// The units these keys move to have to learn of the visit, so it is told even though the unit's
/// task ended; the keys the page did not reach are visited again.
#[test]
fn a_visit_whose_unit_ended_tells_what_it_reached() {
    let ordered = in_order(4);
    let held = holdings(ordered.clone());
    let mut page = ChangePage::of_holdings(&held, None, None);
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
                    visited(&ordered[0], KeyVisit::Settled),
                    visited(&ordered[1], KeyVisit::Left),
                ],
            },
            through: Some(ordered[1].fingerprint()),
        }
    );

    for (cut, next) in [
        (PageCut::UnitEnded, NextVisit::UnitEnded),
        (PageCut::Stopped, NextVisit::Stopped),
    ] {
        let unvisited = ChangePage::of_holdings(&held, None, None);
        assert_eq!(
            unvisited.finish_visit(UNIT, held.start, Some(cut)),
            VisitedPage::unvisited(next)
        );
    }
}

#[test]
fn a_visit_that_names_one_branch_finds_it_only_while_the_unit_holds_it() {
    let ordered = in_order(3);
    let held = holdings(ordered[..2].to_vec());
    let fingerprint = Some(ordered[1].fingerprint());
    let covered = |after, key| keys_of(&ChangePage::of_holdings(&held, after, Some(key)));
    assert_eq!(covered(None, &ordered[1]), ordered[1..=1]);
    assert_eq!(covered(fingerprint, &ordered[1]), []);
    assert_eq!(covered(None, &ordered[2]), []);
}
