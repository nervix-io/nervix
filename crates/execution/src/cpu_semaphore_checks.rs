//! Shuttle checks of the CPU semaphores over their production owner.
//!
//! Layer: test harness.
//! - **Owns.** The interleavings of jobs waiting for a permit, a permit's release, a caller
//!   withdrawing its job, a carrying job's state and a running job's cancellation, on every
//!   semaphore.
//! - **Depends on.** The executor's semaphore forms, memory charges, capacity waits and the model
//!   harness.
//! - **Must not know.** What a job computes, or who submits it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the owner checks declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(outside, reason = "Shuttle owner check harness")
)]

use std::{
    future::Future,
    num::NonZeroUsize,
    pin::{Pin, pin},
    task::Poll,
};

use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_primitives::sync::{StdArc, blocking::Mutex, oneshot};

use crate::{
    CapacityWaits, Charge, CpuPermitCounts, CpuSemaphore, DataKind, ExecutionConfig,
    ExecutionError, Executor, MemoryClass, Reservation,
};

/// Every semaphore, so a check holds for each of them.
const SEMAPHORES: [CpuSemaphore; 3] = [
    CpuSemaphore::DataPath,
    CpuSemaphore::Password,
    CpuSemaphore::Control,
];

/// The order the jobs of a check ran in.
type RunOrder = StdArc<Mutex<Vec<&'static str>>>;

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

/// The charge a job behind `semaphore` runs under in production: operator code reserves accepted
/// work in the node's total, password work charges the credentials class and heavy control work,
/// such as a compile, the bulk class. Shuttle's semaphores refuse a charge of no bytes, so each job
/// is charged some.
fn charge(executor: &Executor, semaphore: CpuSemaphore) -> Reservation {
    let class = charged_class(semaphore);
    executor
        .try_reserve(class, CHARGE_BYTES)
        .assured("the check's few charges fit in every class")
}

fn charged_class(semaphore: CpuSemaphore) -> Charge {
    match semaphore {
        CpuSemaphore::DataPath => DataKind::Completion.into(),
        CpuSemaphore::Password => MemoryClass::Credentials.into(),
        CpuSemaphore::Control => MemoryClass::Commands.into(),
    }
}

/// The bytes each job of a check is charged, as a password job's verification buffer is.
const CHARGE_BYTES: u64 = 64;

fn reserved_bytes(executor: &Executor, semaphore: CpuSemaphore) -> u64 {
    let snapshot = executor.snapshot();
    match semaphore {
        CpuSemaphore::DataPath => snapshot.data.total_bytes,
        CpuSemaphore::Password => snapshot.credentials_memory.reserved_bytes,
        CpuSemaphore::Control => snapshot.commands_memory.reserved_bytes,
    }
}

/// Every permit is back with its semaphore, no job counts as waiting, and every charge is back
/// with its class.
fn assert_every_permit_returned(executor: &Executor) {
    let snapshot = executor.snapshot();
    for (semaphore, permits) in snapshot.semaphores() {
        let name = semaphore.as_str();
        assert_eq!(permits.running, 0, "{name} must get every permit back");
        assert_eq!(
            permits.waiting, 0,
            "{name} must count no job as waiting once each took a permit or gave up"
        );
        assert_eq!(
            reserved_bytes(executor, semaphore),
            0,
            "the jobs behind {name} must return every charge"
        );
    }
}

/// Polls `job` once, reports through `pending` that it waits, and then finishes it. A job behind a
/// semaphore whose every permit is held is pending once it holds its place in the semaphore's
/// queue.
async fn announce_once_pending<F>(job: F, pending: oneshot::Sender<()>) -> F::Output
where
    F: Future,
{
    let mut job = pin!(job);
    std::future::poll_fn(|context| match job.as_mut().poll(context) {
        Poll::Ready(_) => panic!("the semaphore's only permit was expected to stay held"),
        Poll::Pending => Poll::Ready(()),
    })
    .await;
    pending
        .send(())
        .assured("the check waits for the job to hold its place");
    job.await
}

/// Polls `job` once and tells whether it is still pending.
async fn first_poll_pends<F>(job: &mut Pin<Box<F>>) -> bool
where
    F: Future,
{
    std::future::poll_fn(|context| Poll::Ready(job.as_mut().poll(context).is_pending())).await
}

/// The only permit of one semaphore, held by a job until the check lets it exit.
struct HeldPermit {
    release: oneshot::Sender<()>,
    running: nervix_primitives::task::JoinHandle<()>,
}

impl HeldPermit {
    async fn hold(executor: &Executor, semaphore: CpuSemaphore) -> Self {
        let (started, has_started) = oneshot::channel::<()>();
        let (release, released) = oneshot::channel::<()>();
        let holding_charge = charge(executor, semaphore);
        let holder = executor.clone();
        let running = nervix_primitives::task::spawn(async move {
            holder
                .run_behind(semaphore, holding_charge, move |_charge, _cancellation| {
                    started
                        .send(())
                        .assured("the check waits for the holding job to run");
                    released
                        .blocking_recv()
                        .assured("the check releases the permit before it ends");
                })
                .await
                .assured("the holding job takes the semaphore's only permit");
        });
        has_started
            .await
            .assured("the holding job reports once it holds the permit");
        Self { release, running }
    }

    /// Let the holding job exit, so the permit goes to the jobs waiting for it in the order they
    /// asked, and wait for that job.
    async fn release(self) {
        self.release
            .send(())
            .assured("the holding job waits for its release");
        self.running
            .await
            .assured("the holding job ends once released");
    }
}

/// A job waiting for a held permit, and the report its first poll sends once it waits.
struct WaitingJob {
    registered: oneshot::Receiver<()>,
    task: nervix_primitives::task::JoinHandle<Result<(), Report<ExecutionError>>>,
}

impl WaitingJob {
    /// Spawn a job behind `semaphore` that records `label` in `order` when it runs.
    fn spawn(
        executor: &Executor,
        semaphore: CpuSemaphore,
        order: &RunOrder,
        label: &'static str,
    ) -> Self {
        let job_charge = charge(executor, semaphore);
        let (registered, is_registered) = oneshot::channel();
        let waiter = executor.clone();
        let job_order = StdArc::clone(order);
        let task = nervix_primitives::task::spawn(async move {
            announce_once_pending(
                waiter.run_behind(semaphore, job_charge, move |_charge, _cancellation| {
                    job_order.lock().push(label);
                }),
                registered,
            )
            .await
        });
        Self {
            registered: is_registered,
            task,
        }
    }
}

fn held_permit_invariant() {
    shuttle::future::block_on(async {
        let executor = executor();
        for semaphore in SEMAPHORES {
            let order = RunOrder::default();
            let held = HeldPermit::hold(&executor, semaphore).await;
            let first = WaitingJob::spawn(&executor, semaphore, &order, "first");
            first
                .registered
                .await
                .assured("the first job reports once it waits for the held permit");
            let next = WaitingJob::spawn(&executor, semaphore, &order, "next");
            next.registered
                .await
                .assured("the next job reports once it waits behind the first");
            let waiting = executor.snapshot().semaphore(semaphore);
            assert_eq!(waiting.running, 1);
            assert_eq!(
                waiting.waiting, 2,
                "every job that finds every permit held waits, however many already do"
            );

            held.release().await;
            first
                .task
                .await
                .assured("the first job is joined")
                .assured("the first job runs once the permit frees");
            next.task
                .await
                .assured("the next job is joined")
                .assured("the next job runs once the permit frees again");
            assert_eq!(*order.lock(), vec!["first", "next"]);

            // A job whose first poll races the release never misses the permit it frees: it
            // registers before it reads whether a permit is free.
            let held = HeldPermit::hold(&executor, semaphore).await;
            let release = nervix_primitives::task::spawn(held.release());
            let raced_charge = charge(&executor, semaphore);
            executor
                .run_behind(semaphore, raced_charge, |_charge, _cancellation| ())
                .await
                .assured("a job racing the release runs once the permit frees");
            release
                .await
                .assured("the holding job gives its permit back");
            assert_every_permit_returned(&executor);
        }
    });
}

/// Held permits are backpressure: a job that finds every permit held waits for one instead of
/// being refused, however many jobs already wait, and a job whose first poll races the release
/// that frees a permit never misses it.
#[test]
fn shuttle_a_job_that_finds_every_permit_held_waits_until_one_frees() {
    check_random_and_pct(held_permit_invariant);
}

fn arrival_order_invariant() {
    shuttle::future::block_on(async {
        let executor = executor();
        for semaphore in SEMAPHORES {
            let order = RunOrder::default();
            let held = HeldPermit::hold(&executor, semaphore).await;
            let waiting = WaitingJob::spawn(&executor, semaphore, &order, "waiting");
            waiting
                .registered
                .await
                .assured("the waiting job reports once it waits for the held permit");

            // A later job asks after the waiting one, racing the release that frees the permit.
            let late_charge = charge(&executor, semaphore);
            let late_executor = executor.clone();
            let late_order = StdArc::clone(&order);
            let late = nervix_primitives::task::spawn(async move {
                late_executor
                    .run_behind(semaphore, late_charge, move |_charge, _cancellation| {
                        late_order.lock().push("late");
                    })
                    .await
            });
            held.release().await;
            waiting
                .task
                .await
                .assured("the waiting job is joined")
                .assured("the waiting job runs once the permit frees");
            late.await
                .assured("the late job is joined")
                .assured("the late job waits for the permit too and runs");
            assert_eq!(
                *order.lock(),
                vec!["waiting", "late"],
                "the freed permit goes to the job that asked for it first"
            );
            assert_every_permit_returned(&executor);
        }
    });
}

/// A job waiting for a held permit takes it once it frees, ahead of a job that asks after it,
/// whenever that job asks.
#[test]
fn shuttle_a_waiting_job_takes_the_freed_permit_ahead_of_a_later_job() {
    check_random_and_pct(arrival_order_invariant);
}

fn withdrawn_waiter_invariant() {
    shuttle::future::block_on(async {
        let executor = executor();
        for semaphore in SEMAPHORES {
            let order = RunOrder::default();
            let held = HeldPermit::hold(&executor, semaphore).await;
            let withdrawn = WaitingJob::spawn(&executor, semaphore, &order, "withdrawn");
            withdrawn
                .registered
                .await
                .assured("the first waiting job reports once it waits for the held permit");
            let successor = WaitingJob::spawn(&executor, semaphore, &order, "successor");
            successor
                .registered
                .await
                .assured("the second waiting job reports once it waits behind the first");
            assert_eq!(reserved_bytes(&executor, semaphore), 3 * CHARGE_BYTES);
            assert_eq!(executor.snapshot().semaphore(semaphore).waiting, 2);

            withdrawn.task.abort();
            assert!(
                withdrawn.task.await.is_err(),
                "withdrawing a waiting job ends it before a permit is granted to it"
            );
            assert_eq!(
                reserved_bytes(&executor, semaphore),
                2 * CHARGE_BYTES,
                "a withdrawn waiting job returns its charge"
            );
            let abandoned = executor.snapshot().semaphore(semaphore);
            assert_eq!(
                abandoned.waiting, 1,
                "a withdrawn wait stops counting while the job after it still waits"
            );
            assert_eq!(abandoned.running, 1, "a withdrawn job holds no permit");

            held.release().await;
            successor
                .task
                .await
                .assured("the second waiting job is joined")
                .assured("the turn the withdrawn job gave up goes to the job after it");
            assert_eq!(*order.lock(), vec!["successor"]);
            assert_every_permit_returned(&executor);
        }
    });
}

/// A waiting job its caller withdraws gives up its place and returns its charge, holding no
/// permit, and the permit freed next goes to the job waiting after it.
#[test]
fn shuttle_a_withdrawn_waiting_job_gives_its_place_and_charge_to_the_job_after_it() {
    check_random_and_pct(withdrawn_waiter_invariant);
}

fn withdrawn_carrying_job_invariant() {
    shuttle::future::block_on(async {
        let executor = executor();
        let order = RunOrder::default();
        let held = HeldPermit::hold(&executor, CpuSemaphore::DataPath).await;
        let carrying_charge = charge(&executor, CpuSemaphore::DataPath);
        let mut home: Option<&'static str> = None;
        let withdrawn_pending = {
            let job_order = StdArc::clone(&order);
            let mut carrying = Box::pin(executor.run_behind_carrying(
                CpuSemaphore::DataPath,
                carrying_charge,
                "session",
                &mut home,
                move |state, _charge, _cancellation| {
                    job_order.lock().push("carried");
                    (state, ())
                },
            ));
            assert!(
                first_poll_pends(&mut carrying).await,
                "the carrying job waits for the held permit"
            );
            // The freed permit races the caller polling its job again and then withdrawing it, so
            // the job is withdrawn while it waits, once it was granted the permit, once it was
            // dispatched, once a blocking thread took it or after it returned.
            let release = nervix_primitives::task::spawn(held.release());
            nervix_primitives::task::yield_now().await;
            let pending = first_poll_pends(&mut carrying).await;
            nervix_primitives::task::yield_now().await;
            drop(carrying);
            release
                .await
                .assured("the holding job exits after its release");
            pending
        };
        // A blocking thread that took the job runs it to the end, holding its permit until then.
        loop {
            let data_path = executor.snapshot().semaphore(CpuSemaphore::DataPath);
            if data_path.running == 0 && data_path.waiting == 0 {
                break;
            }
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
        let ran = order.lock().contains(&"carried");
        match (withdrawn_pending, ran, home) {
            // Withdrawn before a blocking thread took it: the job never ran and the state is the
            // caller's again.
            (true, false, Some("session")) => {}
            // A blocking thread took the job before the caller withdrew it: it ran to its end with
            // the state, whose outcome nobody waits for any more.
            (true, true, None) => {}
            // The job returned before the caller would have withdrawn it, and handed its state
            // back.
            (false, true, Some("session")) => {}
            outcome => panic!(
                "a withdrawn carrying job either never ran and handed its state back or ran with \
                 it, never both and never neither: (pending, ran, home) = {outcome:?}"
            ),
        }
        assert_every_permit_returned(&executor);
    });
}

/// A caller withdrawing a carrying job races the permit that frees for it: either the job never
/// ran and its state is the caller's again, or a blocking thread took the job and it runs to its
/// end. Every charge and permit returns either way.
#[test]
fn shuttle_a_withdrawn_carrying_job_racing_its_permit_runs_or_hands_its_state_back() {
    check_random_and_pct(withdrawn_carrying_job_invariant);
}

fn running_job_cancellation_invariant() {
    shuttle::future::block_on(async {
        let executor = executor();
        let (started, has_started) = oneshot::channel::<()>();
        let (continue_job, may_continue) = oneshot::channel::<()>();
        let (exited, has_exited) = oneshot::channel();
        let running_charge = charge(&executor, CpuSemaphore::DataPath);
        let running = executor.clone();
        let observer = executor.clone();
        let task = nervix_primitives::task::spawn(async move {
            running
                .run_behind(
                    CpuSemaphore::DataPath,
                    running_charge,
                    move |_charge, cancellation| {
                        started
                            .send(())
                            .assured("the check awaits the running job before withdrawing it");
                        may_continue
                            .blocking_recv()
                            .assured("the check lets the running job inspect cancellation");
                        assert!(
                            cancellation.check().is_err(),
                            "the running job observes cancellation once its caller withdrew"
                        );
                        let at_exit = observer.snapshot();
                        exited
                            .send((
                                at_exit.data.total_bytes,
                                at_exit.semaphore(CpuSemaphore::DataPath).running,
                            ))
                            .assured("the check waits for the job's exit point");
                    },
                )
                .await
                .assured("the running job itself exits normally after observing cancellation");
        });
        has_started
            .await
            .assured("the job reports after taking its permit");

        task.abort();
        assert!(
            task.await.is_err(),
            "withdrawing the running job's caller ends that caller's wait"
        );
        let withdrawn = executor.snapshot();
        assert_eq!(withdrawn.semaphore(CpuSemaphore::DataPath).running, 1);
        assert_eq!(withdrawn.data.total_bytes, CHARGE_BYTES);

        continue_job
            .send(())
            .assured("the running job stays alive after its caller withdrew");
        let (charged_at_exit, running_at_exit) = has_exited
            .await
            .assured("the running job reports what it holds at exit");
        assert_eq!(
            charged_at_exit, CHARGE_BYTES,
            "a running job keeps its charge until it actually exits"
        );
        assert_eq!(
            running_at_exit, 1,
            "a running job keeps its permit until it actually exits"
        );

        // Both come back once the job exits: all of Data can be reserved and the semaphore runs
        // another job.
        let data = executor.data_limits().data.as_u64();
        let whole_class = executor
            .reserve(DataKind::Completion, data)
            .await
            .assured("the withdrawn job eventually returns its whole charge");
        executor
            .run_behind(CpuSemaphore::DataPath, whole_class, |_charge, _| ())
            .await
            .assured("the withdrawn job eventually returns its permit");
        assert_every_permit_returned(&executor);
    });
}

/// A job keeps running when its caller withdraws: it sees cancellation between its own units and
/// holds its charge and its permit until it exits.
#[test]
fn shuttle_a_running_job_observes_cancellation_and_keeps_its_charge_and_permit_until_exit() {
    check_random_and_pct(running_job_cancellation_invariant);
}

fn reported_wait_invariant() {
    shuttle::future::block_on(async {
        let executor = executor();
        let held = HeldPermit::hold(&executor, CpuSemaphore::DataPath).await;
        let waits = CapacityWaits::new();
        let reporting = executor.reporting_waits_to(&waits);

        // The owner watches from a task of its own, so its watch races the submission that begins
        // the wait.
        let (began, has_begun) = oneshot::channel::<()>();
        let watched = waits.clone();
        let watcher = nervix_primitives::task::spawn(async move {
            watched.began().await;
            began
                .send(())
                .assured("the check awaits the owner seeing the wait begin");
            watched.ended().await;
        });
        let waiting_charge = charge(&executor, CpuSemaphore::DataPath);
        let submitted = nervix_primitives::task::spawn(async move {
            reporting
                .run_behind(CpuSemaphore::DataPath, waiting_charge, |_charge, _| "ran")
                .await
        });
        has_begun
            .await
            .assured("the owner sees its job begin waiting while the permit is held");
        assert!(
            waits.is_waiting(),
            "the wait lasts until the job is granted a permit"
        );

        // The freed permit races the owner's watch for the end of the wait.
        held.release().await;
        let ran = submitted
            .await
            .assured("the waiting job is joined")
            .assured("a waiting job runs once a permit is granted to it");
        assert_eq!(ran, "ran");
        watcher
            .await
            .assured("the owner sees the wait end once the freed permit is granted");
        assert!(!waits.is_waiting());
        assert_every_permit_returned(&executor);
    });
}

/// An owner watching its work through `CapacityWaits` sees its job begin waiting for a held
/// permit and sees the wait end once a permit is granted, whichever of its watch and the job's
/// wait comes first.
#[test]
fn shuttle_an_owner_sees_its_job_begin_and_end_waiting_for_a_permit() {
    check_random_and_pct(reported_wait_invariant);
}

fn separate_semaphores_invariant() {
    shuttle::future::block_on(async {
        let executor = executor();
        for held_semaphore in SEMAPHORES {
            for other in SEMAPHORES {
                if other == held_semaphore {
                    continue;
                }
                let held = HeldPermit::hold(&executor, held_semaphore).await;
                let other_charge = charge(&executor, other);
                let value = executor
                    .run_behind(other, other_charge, |_charge, _| 7_u32)
                    .await
                    .assured("work behind one semaphore never waits for another's permits");
                assert_eq!(value, 7);
                let snapshot = executor.snapshot();
                assert_eq!(snapshot.semaphore(held_semaphore).running, 1);
                assert_eq!(snapshot.semaphore(other).waiting, 0);
                held.release().await;
                assert_every_permit_returned(&executor);
            }
        }
    });
}

/// Every permit of one semaphore held, as by operator code that does not return or a long compile,
/// leaves the work behind each other semaphore running: a statement's compile never waits for the
/// data path, and the data path never waits for a compile.
#[test]
fn shuttle_every_held_permit_of_one_semaphore_leaves_the_others_running() {
    check_random_and_pct(separate_semaphores_invariant);
}
