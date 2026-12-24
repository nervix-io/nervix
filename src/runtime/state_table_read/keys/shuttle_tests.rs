//! A page that waits until its node runs the unit it reads and shows the branch tables it walks,
//! explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The wake-up invariant of such a page: whenever the domain's next revision brings the
//!   unit to the node, whenever it puts another partition in the place of one the page walks, and
//!   whenever a partition gets its table, the page goes on once its node has all of it, and not
//!   before.
//! - **Depends on.** The production wait, the partitions' views and the announcements of installed
//!   revisions, and the server Shuttle runner.
//! - **Must not know.** What a page reads of a branch, or how an owner sends its table.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::{sync::Arc, task};

use super::{super::fixtures::tenant, tests::AwaitedPage};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

/// A page walks the tables of two partitions. One of them gets its table. The other never does: the
/// domain's next revision, which also brings the page's unit to the node, puts another partition in
/// its place, and that one gets a table.
fn a_page_beside_the_tables_it_waits_for() {
    shuttle::future::block_on(async {
        let page = Arc::new(AwaitedPage::planned());
        let former = page.install(AwaitedPage::FORMER);
        // It is held to the end, so nothing but the installed revision tells that it was replaced.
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
        let current = page.install(AwaitedPage::CURRENT);
        page.take_over();
        current.replace(1, [(tenant(&page.moving[1]), 1)]);
        owner.await.assured(MODEL_TASK_JOINS);
        reader.await.assured(MODEL_TASK_JOINS);
    });
}

#[test]
fn shuttle_a_page_goes_on_once_its_node_shows_the_tables_it_walks() {
    check_interleavings(a_page_beside_the_tables_it_waits_for);
}
