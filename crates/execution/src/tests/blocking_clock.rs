use std::time::Duration;

use nervix_primitives::{
    sync::oneshot,
    task, thread,
    time::{Instant, timeout},
};

use super::small_executor;
use crate::{CpuSemaphore, MemoryClass};

#[nervix_primitives::test(start_paused = true)]
async fn standalone_cpu_dispatch_keeps_its_caller_clock_paused() {
    let executor = small_executor();
    let (entered, started) = oneshot::channel();
    let (release, released) = oneshot::channel::<()>();
    let worker = task::spawn(async move {
        let charge = executor.charge_nothing(MemoryClass::Management);
        executor
            .run_behind(CpuSemaphore::Control, charge, move |_, _| {
                entered.send(()).expect("the test observes the worker");
                released
                    .blocking_recv()
                    .expect("the test releases the worker");
            })
            .await
    });
    started.await.expect("the worker starts before timing it");

    let (timing, timing_started) = oneshot::channel();
    let external_work = thread::spawn(move || {
        timing_started
            .blocking_recv()
            .expect("the test starts its deadline");
        // The release comes from outside the runtime, as it does for actual blocking work.
        thread::sleep(Duration::from_millis(50));
        release.send(()).expect("the worker still awaits release");
    });
    let started_at = Instant::now();
    let result = timeout(Duration::from_secs(1), async move {
        timing.send(()).expect("the releasing thread is ready");
        worker.await
    })
    .await;
    external_work.join().expect("the releasing thread joins");

    result
        .expect("the caller clock waits for its active blocking work")
        .expect("the worker joins")
        .expect("the CPU job succeeds");
    assert_eq!(Instant::now(), started_at);
}
