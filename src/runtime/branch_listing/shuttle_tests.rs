//! A restored branch that holds a due row back until its unit finds it in its partition's list,
//! explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The ordering invariant of the wait: the branch releases its row only once its unit
//!   confirmed it or input reached it, and then always does, whether that happens before,
//!   during or after the branch starts to wait, and however often other work interrupts the wait.
//!   A branch whose unit ends it instead releases nothing.
//! - **Depends on.** The production hold and signal and the Shuttle runner of the model harness.
//! - **Must not know.** What the branch releases, or how its unit reads the partition's list.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
    mpsc, watch,
};

use super::{BranchListing, HeldRelease};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";
/// How often other work of the branch, such as a snapshot request, interrupts its wait.
const INTERRUPTIONS: usize = 2;

/// What the unit finds when it compares the restored branch with its partition's list.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Comparison {
    /// The list names the branch.
    Listed,
    /// The list no longer names the branch, so the unit ends it.
    Ended,
}

/// How the branch task ended.
#[derive(Debug, PartialEq, Eq)]
enum Ending {
    /// It released its due record.
    Released,
    /// It was stopped while it still held the record back.
    Held,
}

/// The branch task: its one record is due from the start, and it releases it as soon as nothing
/// holds it back. It takes what is ready in the production loop's order: a stop, other work, the
/// confirmation, then input.
async fn branch_task(
    mut release: HeldRelease,
    allowed: Arc<AtomicBool>,
    mut interruptions: mpsc::Receiver<()>,
    mut input: mpsc::Receiver<()>,
    mut stop: watch::Receiver<bool>,
) -> Ending {
    let mut interrupted = true;
    let mut fed = true;
    loop {
        nervix_primitives::task::consume_budget().await;
        if release.is_open() {
            assert!(
                allowed.load(Ordering::SeqCst),
                "the record left before the branch was known to be listed"
            );
            return Ending::Released;
        }
        let listing = release
            .awaited_listing()
            .verified("a hold that is not open waits for a listing");
        nervix_primitives::select! {
            biased;
            stopped = stop.wait_for(|stopped| *stopped) => {
                stopped.assured("the unit stops a branch it ends before it lets go of it");
                return Ending::Held;
            }
            interruption = interruptions.recv(), if interrupted => {
                interrupted = interruption.is_some();
            }
            () = listing.confirmed() => release.open(),
            batch = input.recv(), if fed => {
                match batch {
                    Some(()) => release.open(),
                    None => fed = false,
                }
            }
        }
    }
}

/// The unit compares the branch with its partition's list while other work interrupts the branch
/// and, when `fed`, input reaches it. Input proves that the partition lists the branch, so a unit
/// never ends one it feeds.
fn a_due_record_waits_for_the_comparison(comparison: Comparison, fed: bool) {
    let mut release = HeldRelease::default();
    release.await_listing();
    let listing: BranchListing = release
        .awaited_listing()
        .verified("the hold was just told to wait for a listing");
    let allowed = Arc::new(AtomicBool::new(false));
    shuttle::future::block_on(async {
        let (interrupt, interruptions) = mpsc::channel(1);
        let (feed, input) = mpsc::channel(1);
        let (stop, stopped) = watch::channel(false);
        let branch = nervix_primitives::task::spawn(branch_task(
            release,
            allowed.clone(),
            interruptions,
            input,
            stopped,
        ));
        let interrupting = nervix_primitives::task::spawn(async move {
            for _ in 0..INTERRUPTIONS {
                nervix_primitives::task::consume_budget().await;
                if interrupt.send(()).await.is_err() {
                    // The branch ended, so nothing is left to interrupt.
                    return;
                }
            }
        });
        let feeding = nervix_primitives::task::spawn({
            let allowed = allowed.clone();
            async move {
                if fed {
                    allowed.store(true, Ordering::SeqCst);
                    // A branch the unit confirmed first has released its record and ended.
                    if feed.send(()).await.is_err() {
                        assert!(comparison == Comparison::Listed);
                    }
                }
            }
        });
        match comparison {
            Comparison::Listed => {
                nervix_primitives::task::yield_now().await;
                allowed.store(true, Ordering::SeqCst);
                listing.confirm();
                listing.confirm();
            }
            Comparison::Ended => {
                drop(listing);
                nervix_primitives::task::yield_now().await;
                stop.send_replace(true);
            }
        }
        let expected = match comparison {
            Comparison::Listed => Ending::Released,
            Comparison::Ended => Ending::Held,
        };
        assert_eq!(branch.await.assured(MODEL_TASK_JOINS), expected);
        interrupting.await.assured(MODEL_TASK_JOINS);
        feeding.await.assured(MODEL_TASK_JOINS);
    });
}

#[test]
fn shuttle_a_restored_branch_never_misses_the_confirmation_it_waits_for() {
    check_interleavings(|| a_due_record_waits_for_the_comparison(Comparison::Listed, false));
}

#[test]
fn shuttle_input_and_a_confirmation_may_reach_a_restored_branch_in_any_order() {
    check_interleavings(|| a_due_record_waits_for_the_comparison(Comparison::Listed, true));
}

#[test]
fn shuttle_a_restored_branch_its_unit_ends_releases_nothing() {
    check_interleavings(|| a_due_record_waits_for_the_comparison(Comparison::Ended, false));
}
