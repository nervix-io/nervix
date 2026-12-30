//! How long a page is waited for, by what the page does meanwhile.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The time limit of a page that has nothing to answer with: its waits for others use
//!   the time up, all of them together, and its own work uses up none. A page that has something to
//!   answer with is never given up.
//! - **Depends on.** The progress of a page, a clock a test controls, and the places the executor
//!   admits work to.
//! - **Must not know.** What a page reads, or what its reader does without it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{future::pending, time::Duration};

use futures_util::future::join;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{CpuSemaphore, MemoryClass};
use nervix_primitives::{
    sync::blocking::mpsc,
    time::{sleep, timeout},
};

use super::*;
use crate::runtime::{
    state_table_read::fixtures::PATIENCE,
    test_fixtures::{FilledCpuPlace, single_worker_executor},
};

/// How long the pages of these tests may wait for others.
const LIMIT: Duration = Duration::from_secs(10);

/// What a page of these tests answers.
#[derive(Debug, PartialEq, Eq)]
struct Answer;

/// Asks for `page` and tells its answer and how long that took.
async fn asked<P: Future<Output = Answer>>(
    progress: &ReadProgress,
    page: P,
) -> (Option<Answer>, Duration) {
    let asked_at = Instant::now();
    let begins_by = asked_at
        .checked_add(LIMIT)
        .assured("ten seconds from now is a representable instant");
    let answer = progress.answer_of(page, begins_by).await;
    (answer, asked_at.elapsed())
}

/// A page that goes through many keys before it comes to the first one its reader has not seen
/// needs as long as that takes. Given up at its limit, it would begin at the same place the next
/// time, and be given up there again.
#[nervix_primitives::test(start_paused = true)]
async fn a_page_at_work_is_waited_for_however_long_it_takes() {
    let executor = single_worker_executor();
    let progress = ReadProgress::default();
    let page = async {
        let _attempt = progress.begin(&executor);
        sleep(20 * LIMIT).await;
        Answer
    };
    assert_eq!(asked(&progress, page).await, (Some(Answer), 20 * LIMIT));
}

/// A page that waits for others and has nothing to answer with is given up when its time to begin
/// is over: while it waits for the memory of an attempt, and while an attempt waits for a task.
#[nervix_primitives::test(start_paused = true)]
async fn a_page_that_only_waits_is_given_up_at_its_limit() {
    let progress = ReadProgress::default();
    assert_eq!(asked(&progress, pending::<Answer>()).await, (None, LIMIT));

    let executor = single_worker_executor();
    let page = async {
        let _attempt = progress.begin(&executor);
        progress.wait_for(pending::<Answer>()).await
    };
    assert_eq!(asked(&progress, page).await, (None, LIMIT));
}

/// All waits of a page together stay within its limit, and the time it works in between counts for
/// none of them.
#[nervix_primitives::test(start_paused = true)]
async fn only_the_waits_of_a_page_use_up_its_time() {
    let executor = single_worker_executor();
    let progress = ReadProgress::default();
    // Waits half of its time and works for three times as long, once or twice.
    let turn = async || {
        progress.wait_for(sleep(LIMIT / 2)).await;
        sleep(3 * LIMIT).await;
    };

    let page = async {
        let _attempt = progress.begin(&executor);
        turn().await;
        progress.wait_for(sleep(LIMIT / 4)).await;
        Answer
    };
    let whole = 3 * LIMIT + LIMIT / 2 + LIMIT / 4;
    assert_eq!(asked(&progress, page).await, (Some(Answer), whole));

    let page = async {
        let _attempt = progress.begin(&executor);
        turn().await;
        progress.wait_for(sleep(LIMIT)).await;
        Answer
    };
    assert_eq!(asked(&progress, page).await, (None, 4 * LIMIT));
}

/// A page that has examined something answers with that, so whoever waits for it lets it end by
/// itself, also when it waits for others on the way.
#[nervix_primitives::test(start_paused = true)]
async fn a_page_that_has_something_to_answer_with_ends_by_itself() {
    let executor = single_worker_executor();
    let progress = ReadProgress::default();
    let page = async {
        let _attempt = progress.begin(&executor);
        progress.examine();
        progress.wait_for(sleep(5 * LIMIT)).await;
        Answer
    };
    assert_eq!(asked(&progress, page).await, (Some(Answer), 5 * LIMIT));
}

/// An attempt that ran out of memory gives up all it had examined. The page then waits for more
/// memory with nothing to answer with, as it did before the attempt.
#[nervix_primitives::test(start_paused = true)]
async fn an_attempt_that_ends_without_an_answer_leaves_the_page_waiting() {
    let executor = single_worker_executor();
    let progress = ReadProgress::default();
    let page = async {
        let attempt = progress.begin(&executor);
        progress.come_to_branch();
        progress.examine();
        sleep(3 * LIMIT).await;
        drop(attempt);
        pending().await
    };
    assert_eq!(asked(&progress, page).await, (None, 4 * LIMIT));
    assert_eq!(
        progress.branches(),
        1,
        "what the last attempt came to is still told"
    );

    let _attempt = progress.begin(&executor);
    assert_eq!(progress.branches(), 0, "a new attempt comes to them again");
}

/// Work of a page that finds every permit taken waits for others. Work that has its permit does
/// not, however long it runs.
#[nervix_primitives::test]
async fn work_of_a_page_waits_until_it_has_its_permit() {
    const SHORT: Duration = Duration::from_millis(100);
    let executor = single_worker_executor();
    let progress = ReadProgress::default();
    let by = |time| {
        Instant::now()
            .checked_add(time)
            .assured("a moment from now is a representable instant")
    };

    let filled = FilledCpuPlace::fill(&executor, CpuSemaphore::Control).await;
    let page = async {
        let attempt = progress.begin(&executor);
        let work = attempt.executor();
        work.run_behind(
            CpuSemaphore::Control,
            work.charge_nothing(MemoryClass::Commands),
            |_charge, _cancellation| Answer,
        )
        .await
        .assured("the executor runs what it admitted")
    };
    let answer = timeout(PATIENCE, progress.answer_of(page, by(SHORT)))
        .await
        .assured("a page that waits for a permit is given up at its limit");
    assert_eq!(answer, None);
    filled.release().await;

    // The work has its permit at once and holds it until long after the limit.
    let (release, held) = mpsc::channel::<()>();
    let page = async {
        let attempt = progress.begin(&executor);
        let work = attempt.executor();
        work.run_behind(
            CpuSemaphore::Control,
            work.charge_nothing(MemoryClass::Commands),
            move |_charge, _cancellation| {
                held.recv().assured("the test releases the work it holds");
                Answer
            },
        )
        .await
        .assured("the executor runs what it admitted")
    };
    let released = async {
        sleep(3 * SHORT).await;
        release
            .send(())
            .assured("the work waits until the test releases it");
    };
    let answered = progress.answer_of(page, by(SHORT));
    let (answer, ()) = timeout(PATIENCE, join(answered, released))
        .await
        .assured("a page answers once its work is done");
    assert_eq!(answer, Some(Answer));
}
