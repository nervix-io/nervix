//! Exercise notification and cancellation with the actual armed work count.

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_primitives::{
    sync::{Arc, atomic::AtomicUsize},
    task::{consume_budget, spawn, yield_now},
};

use super::{DrainCount, OBSERVED, Ordering};

fn explore(check: impl Fn() + Send + Sync + Clone + 'static) {
    check_random(check.clone(), 1_000);
    check_pct(check, 1_000, 3);
}

#[test]
fn shuttle_the_last_release_wakes_a_registered_drain() {
    explore(|| {
        shuttle::future::block_on(async {
            let count = Arc::new(DrainCount::default());
            count.add(1);
            let publisher = count.clone();
            let finishing = spawn(async move { publisher.subtract(1) });
            let observation = count.observe();
            let changed = observation.signal().notified();
            if count.read() != 0 {
                changed.await;
            }
            assert_eq!(count.read(), 0, "the drain sees the last item leave");
            finishing.await.assured("the publisher completes its work");
        })
    });
}

#[test]
fn shuttle_a_drain_coalesces_a_burst_and_disarms_when_cancelled() {
    explore(|| {
        shuttle::future::block_on(async {
            let count = Arc::new(DrainCount::default());
            count.add(3);
            let observer = count.observe();
            let mut changed = Box::pin(observer.signal().notified());
            assert_eq!(count.read(), 3);
            assert!(futures_util::poll!(changed.as_mut()).is_pending());

            let publisher = count.clone();
            let burst = spawn(async move {
                publisher.subtract(1);
                publisher.subtract(1);
            });
            burst
                .await
                .assured("both releases finish before the reread");
            changed.await;
            assert_eq!(count.read(), 1, "one reread sees both releases");

            let mut cancelled = Box::pin(observer.signal().notified());
            assert!(futures_util::poll!(cancelled.as_mut()).is_pending());
            let publisher = count.clone();
            let finishing = spawn(async move { publisher.subtract(1) });
            drop(cancelled);
            drop(observer);
            assert_eq!(count.word.load(Ordering::Acquire) & OBSERVED, 0);
            finishing.await.assured("the final release completes");
            assert_eq!(count.read(), 0);
        })
    });
}

/// An owner that has more work to start, which nobody waits for, starts none while a drain is
/// registered. The drain therefore waits for the work it found and at most the one item whose start
/// it raced, however much the owner has left, and the owner goes on once the drain has ended.
#[test]
fn shuttle_an_owner_with_more_work_to_start_lets_a_drain_end_and_goes_on_after_it() {
    const ITEMS: usize = 3;
    explore(|| {
        shuttle::future::block_on(async {
            let count = Arc::new(DrainCount::default());
            let begun = Arc::new(AtomicUsize::new(0));
            let owner = spawn({
                let count = count.clone();
                let begun = begun.clone();
                async move {
                    for _ in 0..ITEMS {
                        consume_budget().await;
                        count.unobserved().await;
                        count.add(1);
                        begun.fetch_add(1, Ordering::AcqRel);
                        yield_now().await;
                        count.subtract(1);
                    }
                }
            });

            let observer = count.observe();
            let found = begun.load(Ordering::Acquire);
            loop {
                consume_budget().await;
                let changed = observer.signal().notified();
                if count.read() == 0 {
                    break;
                }
                changed.await;
            }
            let drained = begun.load(Ordering::Acquire);
            assert!(
                drained <= found + 1,
                "a registered drain waited while the owner began {} further items",
                drained - found,
            );

            drop(observer);
            owner.await.assured("the owner starts all its work");
            assert_eq!(
                begun.load(Ordering::Acquire),
                ITEMS,
                "the end of the drain lets the owner go on"
            );
            assert_eq!(count.read(), 0);
        })
    });
}
