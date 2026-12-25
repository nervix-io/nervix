//! What a page is doing while whoever asked for it waits for its answer.
//!
//! Layer: data plane.
//! - **Owns.** Telling a page that works from one that waits for others, how far the page has come,
//!   and when a page that has nothing to answer with is given up.
//! - **Depends on.** The waits for capacity that the page's executor reports.
//! - **Must not know.** What a page reads, what it waits for, or what its reader does without it.
//!
//! The time limit of a read bounds what a page waits for. It does not bound what the page itself
//! does until it has something to answer with. A page may have to go through millions of keys
//! before it comes to the first one its reader has not seen. Were it given up halfway because its
//! time is over, the next page would begin at the same place and be given up there too, and the
//! read would never go on.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the boundary declared above")
)]

#[cfg(test)]
mod tests;

use std::{
    future::Future,
    pin::{Pin, pin},
    task::Poll,
};

use meticulous::OptionExt as _;
use nervix_execution::{CapacityWaits, Executor};
use nervix_primitives::{
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
    time::{Instant, timeout_at},
};

/// What a page is doing, which whoever waits for the page can follow.
#[derive(Debug, Default)]
pub(crate) struct ReadProgress {
    /// Whether the page is in an attempt, and does not wait for others there.
    at_work: AtomicBool,
    /// Whether the attempt has examined anything, so the page has something to answer with.
    examined: AtomicBool,
    /// How many branches the attempt has come to.
    branches: AtomicU64,
    /// Tells when work the attempt has submitted waits for a permit or for memory.
    capacity: CapacityWaits,
}

/// One attempt at a page, within the memory the page has waited for. When it ends without an
/// answer, the page has nothing to answer with again and waits for more memory.
pub(crate) struct PageAttempt<'a> {
    progress: &'a ReadProgress,
    executor: Executor,
}

impl PageAttempt<'_> {
    /// What the page submits its work through, so that its progress tells when that work waits.
    pub(crate) fn executor(&self) -> &Executor {
        &self.executor
    }
}

impl Drop for PageAttempt<'_> {
    fn drop(&mut self) {
        self.progress.at_work.store(false, Ordering::Relaxed);
        self.progress.examined.store(false, Ordering::Relaxed);
    }
}

impl ReadProgress {
    /// The page begins to work within `executor`, or begins again within a larger share.
    pub(crate) fn begin(&self, executor: &Executor) -> PageAttempt<'_> {
        self.branches.store(0, Ordering::Relaxed);
        self.at_work.store(true, Ordering::Relaxed);
        PageAttempt {
            progress: self,
            executor: executor.reporting_waits_to(&self.capacity),
        }
    }

    /// Waits for what `page`, whose progress this is, answers. A page that has examined nothing is
    /// given up once it has waited for others until `begins_by`, and there is no answer then. The
    /// time the page works moves that instant on, because only waiting uses it up. A page that has
    /// examined something ends by itself.
    pub(crate) async fn answer_of<T>(
        &self,
        page: impl Future<Output = T>,
        mut begins_by: Instant,
    ) -> Option<T> {
        let mut page = pin!(page);
        loop {
            nervix_primitives::task::consume_budget().await;
            let waited = nervix_primitives::declare_timer!(
                deadline,
                "Bounds how long a page that has examined nothing waits for others",
                timeout_at(begins_by, while_so(page.as_mut(), || self.is_waiting())),
            )
            .await;
            match waited {
                Ok(Some(answer)) => return Some(answer),
                Ok(None) => {}
                Err(_) => return None,
            }
            let works_from = Instant::now();
            if let Some(answer) = while_so(page.as_mut(), || !self.is_waiting()).await {
                return Some(answer);
            }
            // An instant that is further away than the clock can tell needs no moving.
            if let Some(later) = begins_by.checked_add(works_from.elapsed()) {
                begins_by = later;
            }
        }
    }

    /// How many branches of its unit the page has come to, also those it found no row in. State
    /// without branches counts as one.
    pub(crate) fn branches(&self) -> u64 {
        self.branches.load(Ordering::Relaxed)
    }

    /// Whether the page has nothing to answer with and waits for others: for the memory it works
    /// within, for a permit, or for what another task does.
    fn is_waiting(&self) -> bool {
        if self.examined.load(Ordering::Relaxed) {
            return false;
        }
        !self.at_work.load(Ordering::Relaxed) || self.capacity.is_waiting()
    }

    /// The page has examined something.
    pub(super) fn examine(&self) {
        self.examined.store(true, Ordering::Relaxed);
    }

    /// The page comes to one more branch. Only the page itself counts them.
    pub(super) fn come_to_branch(&self) {
        let branches = self
            .branches()
            .checked_add(1)
            .assured("a unit has fewer branches than a u64 counts");
        self.branches.store(branches, Ordering::Relaxed);
    }

    /// Awaits what `others` do for the page. It does nothing itself meanwhile.
    pub(super) async fn wait_for<T>(&self, others: impl Future<Output = T>) -> T {
        self.at_work.store(false, Ordering::Relaxed);
        let answer = others.await;
        self.at_work.store(true, Ordering::Relaxed);
        answer
    }
}

/// Awaits `page` for as long as `condition` holds, or answers nothing once it does not. The
/// condition changes only while the page is polled, so nothing has to wake a wait for it.
async fn while_so<T>(
    mut page: Pin<&mut impl Future<Output = T>>,
    condition: impl Fn() -> bool,
) -> Option<T> {
    std::future::poll_fn(|context| match page.as_mut().poll(context) {
        Poll::Ready(answer) => Poll::Ready(Some(answer)),
        Poll::Pending if condition() => Poll::Pending,
        Poll::Pending => Poll::Ready(None),
    })
    .await
}
