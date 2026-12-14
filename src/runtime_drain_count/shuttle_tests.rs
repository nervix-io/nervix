//! Exercise notification and cancellation with the actual armed work count.

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_primitives::{sync::Arc, task::spawn};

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
