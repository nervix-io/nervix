//! An owner is told exactly while its work waits for a permit of a busy semaphore or for room in a
//! full memory class, and never for work that is admitted at once.

use std::{future::Future, num::NonZeroUsize, pin::pin, task::Poll, time::Duration};

use nervix_primitives::{task::JoinHandle, time::timeout};

use super::*;
use crate::{
    CpuPermitCounts, CpuSemaphore, DataKind, ExecutionConfig, Executor, MemoryClass,
    cpu_semaphore::HeldPermit,
};

const WAIT: Duration = Duration::from_secs(30);

/// An executor with one permit in every CPU semaphore.
fn single_worker_executor() -> Executor {
    let one = NonZeroUsize::MIN;
    Executor::new(ExecutionConfig {
        permits: CpuPermitCounts {
            data_path: one,
            password: one,
            control: one,
        },
        connector_blocking_permits: Some(one),
        ..ExecutionConfig::default()
    })
    .expect("the default budgets hold the default operation limits")
}

/// The only permit of one semaphore, held by the test itself until it releases it, with a job
/// already waiting behind it, so the job a test submits next waits behind that one too.
///
/// The hold parks no thread. In the Turmoil build a blocking job runs as one step of the simulated
/// scheduler, so a job that blocked until the test released it would stop the only thread the
/// release can run on.
struct BusySemaphore {
    permit: HeldPermit,
    waiting: JoinHandle<()>,
}

impl BusySemaphore {
    async fn fill(executor: &Executor, semaphore: CpuSemaphore) -> Self {
        let permit = executor.hold_permit(semaphore).await;
        let submitting = executor.clone();
        let waiting = nervix_primitives::task::spawn(async move {
            submitting
                .run_behind(
                    semaphore,
                    submitting.charge_nothing(MemoryClass::Commands),
                    |_, _| (),
                )
                .await
                .expect("the waiting job runs once the held permit is released");
        });
        while executor.snapshot().semaphore(semaphore).waiting < 1 {
            nervix_primitives::task::yield_now().await;
        }
        Self { permit, waiting }
    }

    /// Release the held permit, which then goes to the waiting jobs in the order they asked, and
    /// wait for the first of them to end.
    async fn release(self) {
        drop(self.permit);
        timeout(WAIT, self.waiting)
            .await
            .expect("the waiting job ends once the held permit is released")
            .expect("the waiting job is joined");
    }
}

/// Poll `future` once, and return it with whether that first poll found it not ready.
async fn first_poll<F: Future + Unpin>(mut future: F) -> (F, bool) {
    let pending = std::future::poll_fn(|context| {
        Poll::Ready(std::pin::Pin::new(&mut future).poll(context).is_pending())
    })
    .await;
    (future, pending)
}

async fn waits_for_a_permit_of(semaphore: CpuSemaphore) {
    let executor = single_worker_executor();
    let busy = BusySemaphore::fill(&executor, semaphore).await;
    let waits = CapacityWaits::new();
    let reporting = executor.reporting_waits_to(&waits);
    let waiting = nervix_primitives::task::spawn(async move {
        reporting
            .run_behind(
                semaphore,
                reporting.charge_nothing(MemoryClass::Commands),
                |_, _| (),
            )
            .await
    });

    timeout(WAIT, waits.began())
        .await
        .expect("the owner is told its job waits for a permit of the busy semaphore");
    assert!(
        waits.is_waiting(),
        "the wait lasts while every permit is held"
    );
    busy.release().await;
    timeout(WAIT, waits.ended())
        .await
        .expect("the owner is told the wait ended once its job took a permit");
    timeout(WAIT, waiting)
        .await
        .expect("the job runs once it takes a permit")
        .expect("the waiting job is joined")
        .expect("a job that waits for a permit runs once it takes one");
    assert!(!waits.is_waiting());
}

#[nervix_primitives::test]
async fn a_cpu_job_waiting_for_a_permit_tells_its_owner_until_it_takes_one() {
    for semaphore in [
        CpuSemaphore::DataPath,
        CpuSemaphore::Password,
        CpuSemaphore::Control,
    ] {
        waits_for_a_permit_of(semaphore).await;
    }
}

#[nervix_primitives::test]
async fn waiting_for_a_connector_permit_reports_capacity_and_clears_on_cancel() {
    let executor = single_worker_executor();
    let held = executor.connector_blocking_permit().await;
    let waits = CapacityWaits::new();
    let reporting = executor.reporting_waits_to(&waits);
    let (waiting, pending) = first_poll(Box::pin(reporting.connector_blocking_permit())).await;
    assert!(pending);
    assert!(waits.is_waiting());
    drop(waiting);
    assert!(!waits.is_waiting());
    drop(held);
    let (ready, pending) = first_poll(Box::pin(reporting.connector_blocking_permit())).await;
    assert!(!pending);
    assert!(!waits.is_waiting());
    drop(ready);
}

/// A job that carries state for its caller reports the same wait.
#[nervix_primitives::test]
async fn a_carrying_cpu_job_tells_its_owner_while_it_waits() {
    let executor = single_worker_executor();
    let busy = BusySemaphore::fill(&executor, CpuSemaphore::DataPath).await;
    let waits = CapacityWaits::new();
    let reporting = executor.reporting_waits_to(&waits);
    let charge = executor
        .try_reserve(DataKind::Completion, 1)
        .expect("the node's total has room");
    let carrying = nervix_primitives::task::spawn(async move {
        let mut home = None;
        reporting
            .run_behind_carrying(
                CpuSemaphore::DataPath,
                charge,
                5_u8,
                &mut home,
                |state, _, _| (state, ()),
            )
            .await
            .map(|()| home)
    });

    timeout(WAIT, waits.began())
        .await
        .expect("the owner is told its carrying job waits for a permit");
    busy.release().await;
    let home = timeout(WAIT, carrying)
        .await
        .expect("the carrying job runs")
        .expect("the carrying task is joined")
        .expect("the carrying job runs once it takes a permit");
    assert_eq!(home, Some(5));
    assert!(!waits.is_waiting());
}

/// A job that takes a free permit at once never waited, so it tells the owner nothing, and a
/// waiting job dropped before it takes a permit ends its wait.
#[nervix_primitives::test]
async fn only_a_job_that_actually_waits_tells_its_owner_and_dropping_it_ends_the_wait() {
    let executor = single_worker_executor();
    let waits = CapacityWaits::new();
    let changes = waits.waiting.subscribe();
    let reporting = executor.reporting_waits_to(&waits);

    reporting
        .run_behind(
            CpuSemaphore::Control,
            reporting.charge_nothing(MemoryClass::Commands),
            |_, _| (),
        )
        .await
        .expect("an idle semaphore admits the job at once");
    assert!(
        !changes
            .has_changed()
            .expect("the count's sender lives in the waits"),
        "a job admitted at once did not tell the owner it waited"
    );
    let busy = BusySemaphore::fill(&executor, CpuSemaphore::Control).await;

    let waiting = Box::pin(reporting.run_behind(
        CpuSemaphore::Control,
        reporting.charge_nothing(MemoryClass::Commands),
        |_, _| panic!("a job dropped while it waits never runs"),
    ));
    let (waiting, pending) = first_poll(waiting).await;
    assert!(pending, "the job waits for a permit of the busy semaphore");
    assert!(waits.is_waiting(), "the owner is told while the job waits");
    drop(waiting);
    assert!(
        !waits.is_waiting(),
        "dropping the waiting job ends its wait at once"
    );
    busy.release().await;
    let control = executor.snapshot().semaphore(CpuSemaphore::Control);
    assert_eq!(control.waiting, 0);
    assert_eq!(control.running, 0);
}

/// A charge that a memory class cannot grant yet tells the owner until the room it waits for is
/// returned.
#[nervix_primitives::test]
async fn a_charge_waiting_for_memory_room_tells_its_owner_until_it_is_granted() {
    let executor = single_worker_executor();
    let capacity = executor.memory(MemoryClass::Management).capacity_bytes;
    let held = executor
        .try_reserve(MemoryClass::Management, capacity)
        .expect("the untouched class grants its whole capacity");
    let waits = CapacityWaits::new();
    let reporting = executor.reporting_waits_to(&waits);
    let mut charge = pin!(reporting.reserve(MemoryClass::Management, 1));
    let pending =
        std::future::poll_fn(|context| Poll::Ready(charge.as_mut().poll(context).is_pending()))
            .await;
    assert!(pending, "a full class holds the charge back");
    assert!(
        waits.is_waiting(),
        "the owner is told while the charge waits"
    );

    drop(held);
    let granted = timeout(WAIT, charge)
        .await
        .expect("the charge is granted once room returns")
        .expect("the class grants the charge");
    assert!(!waits.is_waiting());
    assert_eq!(granted.bytes(), 1);
}
