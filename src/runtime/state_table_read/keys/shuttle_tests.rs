//! A page that waits until its node runs the unit it reads and shows the branch tables it walks,
//! and a page that reads these tables while a branch moves between them, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The wake-up invariants of such a page. Whenever the domain's next revision brings the
//!   unit to the node, whenever a move puts another partition in the place of one the page walks,
//!   and whenever a partition gets its table, the page goes on once its node has all of it, and not
//!   before. Whenever the application of that revision ends without the unit, the page stops
//!   waiting. A table that may lack a restored branch lists nothing, whenever the owner's present
//!   table takes its place. And the invariant that a page lists a branch that moves, whatever the
//!   node heard of the move, once a table here told of the branch or its next unit takes it over.
//! - **Depends on.** The production wait, the partitions' views, the announcements of installed
//!   revisions, of ended applications and of changed partition services, the model of a node that
//!   follows the partitions a branch moves between, and the server Shuttle runner.
//! - **Must not know.** What a page reads of a branch, or how an owner sends its table.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::{check_interleavings, check_pct, check_random};
use nervix_models::{
    ClusterParameterChange, ClusterParameterUpdates, ClusterParameterValues, ModelKind, RelayName,
    StateTableRef,
};
use nervix_primitives::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task,
};

use super::{
    super::fixtures::{TableNode, layout, tenant},
    tests::AwaitedPage,
    *,
};
use crate::runtime::{
    parametrizer_partition::{Beginning, FollowingNode, News, moving_key},
    test_fixtures::{let_the_raced_work_go_on, named},
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

/// Ten years. Shuttle ends every wait of less than a year at once, so a page that asked an owner
/// again any sooner would do nothing else.
const NEVER: Duration = Duration::from_secs(10 * 365 * 86_400);

/// The node of a check. It reaches no owner, and a page there that asked for a table in vain asks
/// for it no more, so whatever wakes the page is an announcement of the node itself.
fn node_out_of_reach() -> Runtime {
    let asks_once = ClusterParameterUpdates::try_from(vec![
        ClusterParameterChange::OwnershipHandoffPollInterval(NEVER),
    ])
    .assured("one assignment is a complete cluster parameter update");
    let parameters = ClusterParameterValues::default()
        .changed(&asks_once)
        .assured("no other parameter depends on how often an owner is asked again");
    let runtime = Runtime::default();
    runtime.install_cluster_parameters(parameters);
    runtime
}

/// A page walks the tables of two partitions. One of them gets its table. The other never does: once
/// the node has applied the revision that brings the page's unit, a move puts another partition in
/// its place, and that one gets a table. The rest of that move's schedule is still to come.
fn a_page_beside_the_tables_it_waits_for() {
    shuttle::future::block_on(async {
        let page = Arc::new(AwaitedPage::planned_on(node_out_of_reach()));
        let former = page.install(AwaitedPage::FORMER);
        // It is held to the end, so nothing but the changed service tells that it was replaced.
        let _replaced = page.install(AwaitedPage::CURRENT);
        let reader = task::spawn({
            let page = page.clone();
            async move {
                page.follow().await;
                page.assert_comes_to(&page.moving);
            }
        });
        let owner = task::spawn({
            let page = page.clone();
            async move { former.replace(1, [(tenant(&page.moving[0]), 1)]) }
        });
        page.take_over();
        page.node
            .runtime
            .record_applied_runtime_revision(AwaitedPage::REVISION, []);
        let current = page.install(AwaitedPage::CURRENT);
        current.replace(1, [(tenant(&page.moving[1]), 1)]);
        owner.await.assured(MODEL_TASK_JOINS);
        reader.await.assured(MODEL_TASK_JOINS);
    });
}

/// A page waits for a unit that never comes, because the node's application of the revision that
/// brings it ends in a failure.
fn a_page_beside_an_application_that_fails() {
    shuttle::future::block_on(async {
        let page = Arc::new(AwaitedPage::planned_on(node_out_of_reach()));
        let reader = task::spawn({
            let page = page.clone();
            async move { page.follow().await }
        });
        page.node
            .runtime
            .record_failed_runtime_application(AwaitedPage::REVISION);
        reader.await.assured(MODEL_TASK_JOINS);
    });
}

/// The table of a node that was out of reach lacks a branch, which a unit of the node restored. The
/// owner's present table arrives before the page looks, beside it, or while it waits.
fn a_page_beside_a_table_that_lacks_a_restored_branch() {
    shuttle::future::block_on(async {
        let page = Arc::new(AwaitedPage::planned_on(node_out_of_reach()));
        page.take_over();
        page.install(AwaitedPage::FORMER).replace(1, []);
        let current = page.install(AwaitedPage::CURRENT);
        current.replace(1, [(tenant(&page.moving[0]), 1)]);
        page.node.restore_branches_of(AwaitedPage::CURRENT);
        let reader = task::spawn({
            let page = page.clone();
            async move {
                page.follow().await;
                page.assert_comes_to(&page.moving);
            }
        });
        let present = page.moving.iter().map(|name| (tenant(name), 1));
        current.replace(2, present);
        reader.await.assured(MODEL_TASK_JOINS);
    });
}

/// A read of the unit that a branch moves to, on a node that follows both partitions and runs that
/// unit.
struct ReadBesideAMove {
    table: TableNode,
    node: Arc<FollowingNode>,
    beginning: Beginning,
    /// Whether the unit began to take over what the branch keeps.
    takes_over: Arc<AtomicBool>,
}

impl ReadBesideAMove {
    async fn start(beginning: Beginning) -> Self {
        let table = TableNode::of_partitions(
            node_out_of_reach(),
            ModelKind::Relay,
            "events",
            beginning.epoch(),
            std::iter::empty(),
        );
        let node = FollowingNode::start_on(
            table.runtime.clone(),
            table.domain.clone(),
            table.parametrizer(),
            beginning,
        )
        .await;
        Self {
            table,
            node: Arc::new(node),
            beginning,
            takes_over: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Reads a page that begins with the unit's first branch, as soon as the node shows the tables
    /// for it. Where they tell of the branch that moves, the page waits for nobody. Where the count
    /// tells which partition gets a key, the page asks for the keys of the unit's partition alone.
    async fn read_a_page(&self) {
        let table = StateTableRef::Relay(named::<RelayName>("events"));
        let mut read = self.table.read(&table, &layout(&[]));
        let change = self.node.change_of_next();
        read.unit = change.unit;
        if !change.needs_key_lookup() {
            read.copies = StateTableCopies::PlacedIn(change.unit);
        }
        let runtime = &self.table.runtime;
        loop {
            task::consume_budget().await;
            let taken_over = self.takes_over.load(Ordering::SeqCst);
            let branches = runtime
                .table_branches(read.read_unit(), read.placed)
                .assured("the fixture installed the unit of the page");
            let page = match branches.published(runtime, &read, &self.table.node) {
                Ok(page) => page,
                Err(refused) => {
                    assert!(matches!(
                        refused.current_context(),
                        ProcessorStatePageError::Unlisted
                    ));
                    assert!(
                        !self.beginning.knows_the_branch(),
                        "the tables here tell of the branch, so the page needs no owner's answer"
                    );
                    runtime
                        .follow_read_unit(read.read_unit(), read.placed, AwaitedPage::REVISION)
                        .await;
                    continue;
                }
            };
            assert!(
                comes_to_the_moving_branch(page.branches)
                    || !(taken_over || self.beginning.knows_the_branch()),
                "the page leaves the branch out and would look complete"
            );
            return;
        }
    }
}

fn comes_to_the_moving_branch(mut branches: UnitBranches) -> bool {
    let moving = moving_key();
    while let Some(next) = branches.next() {
        let (NextBranch::Listed(branch) | NextBranch::Elsewhere(branch)) = next;
        if branch.key() == Some(&moving) {
            return true;
        }
    }
    false
}

/// A read goes on while the unit takes a branch over that moves to its partition, and while another
/// unit of the node looks where the branch is. The node gets of each decision of the partitions'
/// owners what the schedule picks.
fn a_read_beside_a_takeover(beginning: Beginning) {
    shuttle::future::block_on(async move {
        let read = Arc::new(ReadBesideAMove::start(beginning).await);
        let moving = task::spawn(FollowingNode::move_branch_into_unit(
            read.node.clone(),
            News::any,
            read.takes_over.clone(),
        ));
        let looking = task::spawn({
            let node = read.node.clone();
            async move {
                let_the_raced_work_go_on().await;
                for _ in 0..3 {
                    node.look();
                    task::yield_now().await;
                }
            }
        });
        let reader = task::spawn({
            let read = read.clone();
            async move {
                let_the_raced_work_go_on().await;
                for _ in 0..2 {
                    read.read_a_page().await;
                    task::yield_now().await;
                }
            }
        });
        for work in [moving, looking, reader] {
            work.await.assured(MODEL_TASK_JOINS);
        }
        read.node.stop();
    });
}

#[test]
fn shuttle_a_page_goes_on_once_its_node_shows_the_tables_it_walks() {
    check_interleavings(a_page_beside_the_tables_it_waits_for);
}

#[test]
fn shuttle_a_page_stops_waiting_once_the_application_it_waits_for_has_failed() {
    check_interleavings(a_page_beside_an_application_that_fails);
}

#[test]
fn shuttle_a_page_lists_nothing_by_a_table_that_may_lack_a_restored_branch() {
    check_interleavings(a_page_beside_a_table_that_lacks_a_restored_branch);
}

/// The node can be out of reach of either owner for any part of the move, and of the branch's
/// beginning too.
#[test]
fn shuttle_a_page_never_leaves_out_a_branch_that_moves() {
    for beginning in Beginning::ALL {
        let model = move || a_read_beside_a_takeover(beginning);
        check_random(model, 1_000);
        check_pct(model, 1_000, 3);
    }
}
