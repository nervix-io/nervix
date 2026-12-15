//! Ordinary regressions for the CPU semaphores over their production owner.
//!
//! Layer: test harness.
//! - **Owns.** A job run behind each semaphore, a job that panics, a carrying job that runs or is
//!   withdrawn while it waits, and the counts each semaphore reports for them.
//! - **Depends on.** The executor's semaphore forms, memory charges and the primitive boundary's
//!   threads and channels.
//! - **Must not know.** What a job computes, or who submits it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the owner regressions declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(outside, reason = "ordinary owner regression harness")
)]

use std::{future::Future as _, num::NonZeroUsize, task::Poll};

use meticulous::ResultExt as _;
use nervix_primitives::sync::oneshot;

use crate::{
    Charge, CpuPermitCounts, CpuSemaphore, DataKind, ExecutionConfig, ExecutionError, Executor,
    MemoryClass,
};

/// An executor whose semaphores have one permit each, so one held job fills a semaphore.
fn executor() -> Executor {
    Executor::new(ExecutionConfig {
        permits: CpuPermitCounts {
            data_path: NonZeroUsize::MIN,
            password: NonZeroUsize::MIN,
            control: NonZeroUsize::MIN,
        },
        ..ExecutionConfig::default()
    })
    .assured("one permit for each semaphore keeps the default budgets and operation limits")
}

/// What a job behind `semaphore` is charged to in production.
fn charged_class(semaphore: CpuSemaphore) -> Charge {
    match semaphore {
        CpuSemaphore::DataPath => DataKind::Completion.into(),
        CpuSemaphore::Password => MemoryClass::Credentials.into(),
        CpuSemaphore::Control => MemoryClass::Bulk.into(),
    }
}

/// The bytes each job of these tests is charged, as a password job's verification buffer is.
const CHARGE_BYTES: u64 = 64;

fn reserved_bytes(executor: &Executor, semaphore: CpuSemaphore) -> u64 {
    let snapshot = executor.snapshot();
    match semaphore {
        CpuSemaphore::DataPath => snapshot.data.total_bytes,
        CpuSemaphore::Password => snapshot.credentials_memory.reserved_bytes,
        CpuSemaphore::Control => snapshot.bulk_memory.reserved_bytes,
    }
}

#[nervix_primitives::test]
async fn a_job_runs_behind_each_semaphore_off_the_async_worker_and_gives_its_permit_back() {
    let executor = executor();
    let caller = nervix_primitives::thread::current().id();
    for semaphore in [
        CpuSemaphore::DataPath,
        CpuSemaphore::Password,
        CpuSemaphore::Control,
    ] {
        let charge = executor
            .try_reserve(charged_class(semaphore), CHARGE_BYTES)
            .assured("an untouched class has room for one small charge");
        let ran_on = executor
            .run_behind(semaphore, charge, |_charge, _cancellation| {
                nervix_primitives::thread::current().id()
            })
            .await
            .assured("a free permit runs the job at once");
        assert_ne!(
            ran_on, caller,
            "a job behind {semaphore:?} runs on a blocking thread, never on its caller's worker"
        );
        let state = executor.snapshot().semaphore(semaphore);
        assert_eq!(state.permits, 1);
        assert_eq!(state.admitted, 1);
        assert_eq!(state.completed, 1);
        assert_eq!(
            state.running, 0,
            "the permit is back once the caller hears the outcome"
        );
        assert_eq!(state.waiting, 0);
        assert_eq!(reserved_bytes(&executor, semaphore), 0);
    }
}

#[nervix_primitives::test]
async fn a_job_that_panics_is_reported_by_its_semaphore_and_gives_its_permit_back() {
    let executor = executor();
    let charge = executor
        .try_reserve(DataKind::Completion, CHARGE_BYTES)
        .assured("an untouched class has room for one small charge");
    let outcome = executor
        .run_behind(
            CpuSemaphore::DataPath,
            charge,
            |_charge, _cancellation| -> u32 { panic!("the operator code panics") },
        )
        .await;
    let Err(report) = outcome else {
        panic!("a job that panicked produces no value");
    };
    assert!(
        matches!(
            report.current_context(),
            ExecutionError::JobPanicked { class: "data_path" }
        ),
        "{report:?}"
    );
    let state = executor.snapshot().semaphore(CpuSemaphore::DataPath);
    assert_eq!(state.running, 0);
    assert_eq!(state.completed, 1);
    assert_eq!(reserved_bytes(&executor, CpuSemaphore::DataPath), 0);
}

/// The only data-path permit, held by a job until the test lets it exit.
struct HeldDataPath {
    release: oneshot::Sender<()>,
    running: nervix_primitives::task::JoinHandle<()>,
}

impl HeldDataPath {
    async fn hold(executor: &Executor) -> Self {
        let (started, has_started) = oneshot::channel::<()>();
        let (release, released) = oneshot::channel::<()>();
        let charge = executor
            .try_reserve(DataKind::Completion, CHARGE_BYTES)
            .assured("an untouched class has room for one small charge");
        let holder = executor.clone();
        let running = nervix_primitives::task::spawn(async move {
            holder
                .run_behind(
                    CpuSemaphore::DataPath,
                    charge,
                    move |_charge, _cancellation| {
                        started
                            .send(())
                            .assured("the test waits for the holding job to run");
                        released
                            .blocking_recv()
                            .assured("the test releases the permit before it ends");
                    },
                )
                .await
                .assured("the holding job takes the only permit");
        });
        has_started
            .await
            .assured("the holding job reports once it holds the permit");
        Self { release, running }
    }

    async fn release(self) {
        self.release
            .send(())
            .assured("the holding job waits for its release");
        self.running
            .await
            .assured("the holding job ends once released");
    }
}

#[nervix_primitives::test]
async fn a_carrying_job_withdrawn_while_it_waits_hands_its_state_back_and_returns_its_charge() {
    let executor = executor();
    let held = HeldDataPath::hold(&executor).await;
    let charge = executor
        .try_reserve(DataKind::Completion, CHARGE_BYTES)
        .assured("the class has room for a second small charge");
    let mut home: Option<&'static str> = None;
    {
        let mut carrying = Box::pin(executor.run_behind_carrying(
            CpuSemaphore::DataPath,
            charge,
            "session",
            &mut home,
            |state, _charge, _cancellation| (state, ()),
        ));
        let first =
            std::future::poll_fn(|context| Poll::Ready(carrying.as_mut().poll(context))).await;
        assert!(first.is_pending(), "the job waits for the held permit");
        let waiting = executor.snapshot().semaphore(CpuSemaphore::DataPath);
        assert_eq!(waiting.waiting, 1);
        assert_eq!(waiting.running, 1);
        assert_eq!(
            reserved_bytes(&executor, CpuSemaphore::DataPath),
            2 * CHARGE_BYTES,
            "a waiting job keeps its charge"
        );
    }
    assert_eq!(
        home,
        Some("session"),
        "a withdrawn job hands its state back"
    );
    let withdrawn = executor.snapshot().semaphore(CpuSemaphore::DataPath);
    assert_eq!(withdrawn.waiting, 0, "a withdrawn job no longer waits");
    assert_eq!(withdrawn.running, 1, "a withdrawn job holds no permit");
    assert_eq!(
        reserved_bytes(&executor, CpuSemaphore::DataPath),
        CHARGE_BYTES,
        "a withdrawn job returns its charge"
    );
    held.release().await;
    let released = executor.snapshot().semaphore(CpuSemaphore::DataPath);
    assert_eq!(released.running, 0);
    assert_eq!(
        released.admitted, 1,
        "the withdrawn job was never granted a permit"
    );
}

#[nervix_primitives::test]
async fn a_carrying_job_that_waited_runs_with_its_state_and_hands_it_back_with_its_value() {
    let executor = executor();
    let held = HeldDataPath::hold(&executor).await;
    let charge = executor
        .try_reserve(DataKind::Completion, CHARGE_BYTES)
        .assured("the class has room for a second small charge");
    let mut home: Option<Vec<u32>> = None;
    let value = {
        let mut carrying = Box::pin(executor.run_behind_carrying(
            CpuSemaphore::DataPath,
            charge,
            vec![1, 2],
            &mut home,
            |mut state, _charge, _cancellation| {
                state.push(3);
                let sum = state.iter().sum::<u32>();
                (state, sum)
            },
        ));
        let first =
            std::future::poll_fn(|context| Poll::Ready(carrying.as_mut().poll(context))).await;
        assert!(first.is_pending(), "the job waits for the held permit");
        let release = nervix_primitives::task::spawn(held.release());
        let value = carrying.await.assured("the job runs once the permit frees");
        release.await.assured("the holding job ends once released");
        value
    };
    assert_eq!(value, 6);
    assert_eq!(
        home,
        Some(vec![1, 2, 3]),
        "the job hands back the state it carried"
    );
    let state = executor.snapshot().semaphore(CpuSemaphore::DataPath);
    assert_eq!(state.admitted, 2);
    assert_eq!(state.completed, 2);
    assert_eq!(state.running, 0);
    assert_eq!(state.waiting, 0);
    assert_eq!(reserved_bytes(&executor, CpuSemaphore::DataPath), 0);
}
