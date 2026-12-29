//! The per-domain publication boundary used by a quiesced backup cut.
//!
//! Layer: data plane.
//! - **Owns.** Ordering branch-task state publications against the database view a backup opens, and
//!   the wait of the publications that must not enter a cut once it asked for that view.
//! - **Depends on.** The shared atomic primitive boundary, and the cancellation of the job that takes
//!   a cut.
//! - **Must not know.** Archive sections, domain mutation leases, or the interconnect.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one domain capture generation",
        bound = "at most 32 bits of registered publications; each guard releases one registration",
        reason = "checkpoint callbacks and the synchronous cut serialize publication with the \
                  storage view through atomic registration"
    )
)]

use nervix_execution::{Cancellation, Cancelled};
use nervix_primitives::{
    sync::{
        Arc, Notify,
        atomic::{AtomicU64, Ordering},
    },
    thread,
};

// The low bits count publications that acquired the current generation. Closing a generation
// prevents new publishers from entering; a later generation opens only after its snapshot closes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the capture fence reserves bit thirty-two as its closed flag"
    )
)]
const CLOSED: u64 = 1 << 32;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "capture admissions occupy the bits below the closed flag"
    )
)]
const ACTIVE: u64 = CLOSED - 1;

#[derive(Debug, Default)]
pub(super) struct BackupCaptureFence {
    state: AtomicU64,
    /// The cuts that asked for this fence and have not ended, whether they wait for it or hold it.
    ///
    /// The count makes no other write visible, so its accesses are relaxed. A publisher that finds
    /// it at zero still registers with `state`, and one that waits is woken by `cut_ended`.
    cuts: AtomicU64,
    /// Announces the end of such a cut.
    cut_ended: Notify,
}

/// A publisher registers before it begins encoding or changing its branch-owned checkpoint.
/// No cut closes until this guard has left.
pub(super) struct BackupPublication {
    fence: Arc<BackupCaptureFence>,
}

/// A cut from the moment it asks for the fence until it ends, taken or given up.
struct RequestedCut {
    fence: Arc<BackupCaptureFence>,
}

/// The exclusive storage-view interval of one quiesced cut.
pub(super) struct BackupCut {
    // Dropped after the cut reopened the fence, so the publishers it kept waiting find it open.
    requested: RequestedCut,
}

impl BackupCaptureFence {
    /// Registers a publisher that enters while a cut waits for the fence.
    pub(super) fn publication(fence: &Arc<Self>) -> BackupPublication {
        loop {
            if let Some(publication) = Self::try_publication(fence) {
                return publication;
            }
            thread::yield_now();
        }
    }

    /// Registers a publisher that must not enter a cut that asked for the fence before it.
    ///
    /// A cut reads some of an owner's state before it asks for the fence, as the rows its windows
    /// hold. What leaves there afterwards must not be in the cut a second time, where it arrived. So
    /// this publisher waits until every such cut has ended. It gives its worker thread up for that,
    /// because a publisher the cut waits for can need the thread to go on.
    pub(super) async fn publication_after_cuts(fence: &Arc<Self>) -> BackupPublication {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(publication) = Self::try_publication_after_cuts(fence) {
                return publication;
            }
            let ended = fence.cut_ended.notified();
            if let Some(publication) = Self::try_publication_after_cuts(fence) {
                return publication;
            }
            ended.await;
        }
    }

    /// Registers a publisher unless a cut has asked for the fence and not ended.
    fn try_publication_after_cuts(fence: &Arc<Self>) -> Option<BackupPublication> {
        if fence.cuts.load(Ordering::Relaxed) != 0 {
            return None;
        }
        Self::try_publication(fence)
    }

    /// Registers a publisher unless a cut holds the fence.
    fn try_publication(fence: &Arc<Self>) -> Option<BackupPublication> {
        loop {
            let state = fence.state.load(Ordering::Relaxed);
            if state & CLOSED != 0 {
                return None;
            }
            assert!(
                state & ACTIVE < ACTIVE,
                "too many concurrent state publications"
            );
            // This acquire reads the cut generation published by close(). If close() wins the
            // race, the CAS fails and this publication must wait for the next generation.
            if fence
                .state
                .compare_exchange_weak(state, state + 1, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                return Some(BackupPublication {
                    fence: fence.clone(),
                });
            }
        }
    }

    /// Closes the fence in an instant in which nobody publishes, and leaves it open until then.
    ///
    /// A publisher may have to wait before it leaves: a guest that is saving gives its worker thread
    /// up, and a partition's owner waits for its followers. If the cut kept other publishers out
    /// meanwhile, they would hold the worker threads they wait on, and the one it waits for could
    /// need one of those to go on.
    ///
    /// A cut whose backup has ended can hold the fence until it next looks at its cancellation. The
    /// next cut waits for it as it does for a publisher.
    ///
    /// The wait ends without a cut once nobody awaits the job that takes it.
    pub(super) fn close(
        fence: &Arc<Self>,
        cancellation: &Cancellation,
    ) -> Result<BackupCut, Cancelled> {
        let requested = RequestedCut::of(fence);
        loop {
            cancellation.check()?;
            let state = fence.state.load(Ordering::Relaxed);
            if state & (CLOSED | ACTIVE) != 0 {
                thread::yield_now();
                continue;
            }
            // The acquire reads the final publisher's release decrement, and so everything that
            // publisher completed before leaving. Earlier decrements form the same RMW sequence.
            // The release is what a publisher of the next generation acquires.
            if fence
                .state
                .compare_exchange_weak(state, state | CLOSED, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                return Ok(BackupCut { requested });
            }
        }
    }

    /// The publications a cut would wait for now.
    #[cfg(test)]
    pub(super) fn publications(&self) -> u64 {
        self.state.load(Ordering::Acquire) & ACTIVE
    }
}

impl RequestedCut {
    fn of(fence: &Arc<BackupCaptureFence>) -> Self {
        fence.cuts.fetch_add(1, Ordering::Relaxed);
        Self {
            fence: fence.clone(),
        }
    }
}

impl Drop for RequestedCut {
    fn drop(&mut self) {
        self.fence.cuts.fetch_sub(1, Ordering::Relaxed);
        self.fence.cut_ended.notify_waiters();
    }
}

impl Drop for BackupPublication {
    fn drop(&mut self) {
        self.fence.state.fetch_sub(1, Ordering::Release);
    }
}

impl Drop for BackupCut {
    fn drop(&mut self) {
        // This relaxed RMW extends close()'s release sequence: a publisher that acquires the
        // opened generation also sees what was written before the cut closed. It advances the
        // generation and clears CLOSED in one atomic operation; no publisher can enter between
        // those events.
        let previous = self
            .requested
            .fence
            .state
            .fetch_add(CLOSED, Ordering::Relaxed);
        assert_eq!(previous & (CLOSED | ACTIVE), CLOSED);
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::pin::pin;

    use futures_util::FutureExt as _;
    use meticulous::ResultExt as _;
    use nervix_execution::{Cancellation, Cancelled, ExecutionConfig, Executor};
    use nervix_primitives::sync::{Arc, oneshot};

    use super::BackupCaptureFence;

    /// A backup can end while its cut still waits for a publisher. The wait ends with it, and the
    /// fence stays open for whoever publishes next.
    #[nervix_primitives::test]
    async fn a_cut_nobody_awaits_any_more_ends_its_wait() {
        let executor = Executor::new(ExecutionConfig::default()).assured("the limits are valid");
        let fence = Arc::new(BackupCaptureFence::default());
        let publication = BackupCaptureFence::publication(&fence);
        let (began, begun) = oneshot::channel();
        let (ended, end) = oneshot::channel();
        let cut = executor.run_blocking(
            executor.charge_nothing(nervix_execution::DataKind::Quiesce),
            {
                let fence = fence.clone();
                move |_charge, cancellation| {
                    began
                        .send(())
                        .assured("the test waits for the cut to begin");
                    ended
                        .send(BackupCaptureFence::close(&fence, cancellation).map(drop))
                        .assured("the test waits for the cut to end");
                }
            },
        );
        nervix_primitives::select! {
            biased;
            _ = cut => panic!("a cut waits for the publisher that registered before it"),
            begun = begun => begun.assured("the cut begins"),
        }

        assert_eq!(end.await.assured("the cut's job ends"), Err(Cancelled));
        drop(BackupCaptureFence::publication(&fence));
        drop(BackupCaptureFence::publication_after_cuts(&fence).await);
        assert_eq!(fence.publications(), 1);
        drop(publication);
    }

    /// This test's only thread takes the cut, polls the publisher behind it and ends the cut.
    #[nervix_primitives::test]
    async fn a_publisher_behind_a_cut_gives_its_thread_up() {
        let fence = Arc::new(BackupCaptureFence::default());
        let cut = BackupCaptureFence::close(&fence, &Cancellation::cooperative())
            .assured("a cooperative cut is never cancelled");
        let mut behind = pin!(BackupCaptureFence::publication_after_cuts(&fence));
        assert!(
            behind.as_mut().now_or_never().is_none(),
            "the publisher waits for the cut"
        );

        drop(cut);

        let publication = behind.await;
        assert_eq!(fence.publications(), 1);
        drop(publication);
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod shuttle_tests {
    use meticulous::ResultExt as _;
    use nervix_execution::Cancellation;
    use nervix_model_harness::shuttle::check_spinning_interleavings;
    use nervix_primitives::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        thread,
    };

    use super::{BackupCaptureFence, CLOSED};

    fn publication_and_cut() {
        let fence = Arc::new(BackupCaptureFence::default());
        let started = Arc::new(AtomicUsize::new(0));
        let saved = Arc::new(AtomicUsize::new(0));
        let publisher = thread::spawn({
            let (fence, started, saved) = (fence.clone(), started.clone(), saved.clone());
            move || {
                let _publication = BackupCaptureFence::publication(&fence);
                started.store(1, Ordering::Relaxed);
                saved.store(1, Ordering::Relaxed);
            }
        });
        let cut = BackupCaptureFence::close(&fence, &Cancellation::cooperative())
            .assured("a cooperative cut is never cancelled");
        if started.load(Ordering::Relaxed) != 0 {
            assert_eq!(
                saved.load(Ordering::Relaxed),
                1,
                "a publication registered before the cut was omitted"
            );
        }
        drop(cut);
        publisher.join().assured("the branch publisher completes");
    }

    /// A publisher spins while the cut holds the generation closed, and the cut spins while a
    /// publication is registered, so each side can wait for the other.
    #[test]
    fn shuttle_backup_cut_includes_pre_cut_branch_publication() {
        check_spinning_interleavings(publication_and_cut);
    }

    /// The first publisher leaves only once the second one has published, as a guest that gave up
    /// its worker thread in the middle of a save goes on only once a thread is free again.
    fn publications_that_depend_on_each_other_and_cut() {
        let fence = Arc::new(BackupCaptureFence::default());
        let published = Arc::new(AtomicUsize::new(0));
        let first = BackupCaptureFence::publication(&fence);
        let second = thread::spawn({
            let (fence, published) = (fence.clone(), published.clone());
            move || {
                let _publication = BackupCaptureFence::publication(&fence);
                published.store(1, Ordering::Release);
            }
        });
        let cut = thread::spawn({
            let fence = fence.clone();
            move || {
                drop(
                    BackupCaptureFence::close(&fence, &Cancellation::cooperative())
                        .assured("a cooperative cut is never cancelled"),
                );
            }
        });
        while published.load(Ordering::Acquire) == 0 {
            thread::yield_now();
        }
        drop(first);
        second.join().assured("the second publisher completes");
        cut.join().assured("the cut completes after both");
    }

    /// A cut that waits for one publisher keeps no other one out, whichever of them came first.
    #[test]
    fn shuttle_a_cut_that_waits_for_a_publication_holds_up_no_other_one() {
        check_spinning_interleavings(publications_that_depend_on_each_other_and_cut);
    }

    /// Two cuts of one domain, as when a backup is taken again while the job of the last one has
    /// not seen yet that nobody awaits it.
    fn cuts_that_overlap() {
        let fence = Arc::new(BackupCaptureFence::default());
        let reading = Arc::new(AtomicUsize::new(0));
        let cut = |fence: Arc<BackupCaptureFence>, reading: Arc<AtomicUsize>| {
            let cut = BackupCaptureFence::close(&fence, &Cancellation::cooperative())
                .assured("a cooperative cut is never cancelled");
            assert_eq!(
                reading.fetch_add(1, Ordering::Relaxed),
                0,
                "two cuts read the domain at the same time"
            );
            thread::yield_now();
            reading.fetch_sub(1, Ordering::Relaxed);
            drop(cut);
        };
        let earlier = thread::spawn({
            let (fence, reading) = (fence.clone(), reading.clone());
            move || cut(fence, reading)
        });
        cut(fence, reading);
        earlier.join().assured("the earlier cut completes");
    }

    #[test]
    fn shuttle_a_cut_waits_for_the_one_before_it() {
        check_spinning_interleavings(cuts_that_overlap);
    }

    /// A guest saves what a window handed on after the cut had read the window's rows and asked for
    /// the fence. An earlier publisher keeps the cut waiting for as long as the schedule likes.
    fn a_publisher_behind_a_cut() {
        let fence = Arc::new(BackupCaptureFence::default());
        let saved = Arc::new(AtomicUsize::new(0));
        let earlier = BackupCaptureFence::publication(&fence);
        let cut = thread::spawn({
            let (fence, saved) = (fence.clone(), saved.clone());
            move || {
                let cut = BackupCaptureFence::close(&fence, &Cancellation::cooperative())
                    .assured("a cooperative cut is never cancelled");
                assert_eq!(
                    saved.load(Ordering::Relaxed),
                    0,
                    "a save that began after the cut asked is in the cut"
                );
                drop(cut);
            }
        });
        let guest = thread::spawn({
            let fence = fence.clone();
            move || {
                // The closed flag, and the generation above it, show a cut that has gone on since.
                while fence.cuts.load(Ordering::Relaxed) == 0
                    && fence.state.load(Ordering::Relaxed) < CLOSED
                {
                    thread::yield_now();
                }
                let _publication =
                    shuttle::future::block_on(BackupCaptureFence::publication_after_cuts(&fence));
                saved.store(1, Ordering::Relaxed);
            }
        });
        drop(earlier);
        cut.join().assured("the cut completes");
        guest
            .join()
            .assured("the guest saves once the cut has ended");
    }

    /// The guest also has to be woken at the cut's end, or the check ends in a deadlock.
    #[test]
    fn shuttle_a_save_that_begins_after_a_cut_asked_is_not_in_it() {
        check_spinning_interleavings(a_publisher_behind_a_cut);
    }
}

#[cfg(all(test, feature = "loom"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod loom_models {
    use meticulous::ResultExt as _;
    use nervix_execution::Cancellation;
    use nervix_model_harness::{
        InvariantId,
        loom::{explore, spawn},
    };
    use nervix_primitives::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use super::BackupCaptureFence;

    const INCLUDED: InvariantId = InvariantId::new("server.backup.cut-includes-publication");
    const GENERATION: InvariantId = InvariantId::new("server.backup.cut-generation");

    #[test]
    fn loom_a_cut_includes_every_registered_publication() {
        explore(INCLUDED, || {
            let fence = Arc::new(BackupCaptureFence::default());
            let payload = Arc::new(AtomicUsize::new(0));
            let publication = BackupCaptureFence::publication(&fence);
            let publisher = spawn({
                let payload = payload.clone();
                move || {
                    payload.store(7, Ordering::Relaxed);
                    drop(publication);
                }
            });
            let cut = BackupCaptureFence::close(&fence, &Cancellation::cooperative())
                .assured("a cooperative cut is never cancelled");
            assert_eq!(
                payload.load(Ordering::Relaxed),
                7,
                "the cut omitted a publication registered before it closed"
            );
            drop(cut);
            publisher
                .join()
                .assured("the publisher completes after the cut opens");
        });
    }

    #[test]
    fn loom_a_publisher_acquires_the_cut_generation() {
        explore(GENERATION, || {
            let fence = Arc::new(BackupCaptureFence::default());
            let marker = Arc::new(AtomicUsize::new(0));
            let publisher = spawn({
                let (fence, marker) = (fence.clone(), marker.clone());
                move || {
                    let publication = BackupCaptureFence::publication(&fence);
                    let generation = fence.state.load(Ordering::Relaxed) >> 33;
                    if generation > 0 {
                        assert_eq!(
                            marker.load(Ordering::Relaxed),
                            1,
                            "a publisher observed the cut generation without its prior writes"
                        );
                    }
                    drop(publication);
                }
            });
            marker.store(1, Ordering::Relaxed);
            let cut = BackupCaptureFence::close(&fence, &Cancellation::cooperative())
                .assured("a cooperative cut is never cancelled");
            drop(cut);
            publisher
                .join()
                .assured("the publisher completes after the cut opens");
        });
    }
}
