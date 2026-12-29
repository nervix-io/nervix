//! The relay dispatch gate, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The fencing and waiter-release invariants the production relay dispatch gate is held
//!   to.
//! - **Depends on.** The gate, the model harness's Shuttle runner, and the task labels and timeout
//!   triggers of Shuttle's Tokio.
//! - **Must not know.** Relays, branches, batches, acknowledgements, or what a dispatch delivers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

// Unmodeled atomics are not Shuttle scheduling points, so each gate and wake record below changes
// in the same scheduling step as the operation it records.
use std::{
    future::Future,
    task::{Context, Wake, Waker},
    time::Duration,
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_primitives::{
    sync::{Arc, StdArc, oneshot},
    time::Instant,
    unmodeled::sync::atomic::{AtomicBool, AtomicUsize, Ordering},
};
use shuttle::rand::{Rng as _, thread_rng};

use super::{RelayDispatchGate, RelayDispatchGateLease};

const RANDOM_ITERATIONS: usize = 1_000;
const PCT_ITERATIONS: usize = 1_000;
const PCT_DEPTH: usize = 3;

/// Explores `invariant` under Shuttle's random scheduler and then under its PCT scheduler.
fn explore<F>(invariant: F)
where
    F: Fn() + Clone + Send + Sync + 'static,
{
    check_random(invariant.clone(), RANDOM_ITERATIONS);
    check_pct(invariant, PCT_ITERATIONS, PCT_DEPTH);
}

/// A fence deadline no check outlives, so only a release ends the engagement.
fn far_future_deadline(anchor: Instant) -> Instant {
    anchor
        .checked_add(Duration::from_secs(86_400))
        .assured("the monotonic clock represents one day past the check's anchor")
}

/// What the gate check tasks hold. A task raises a record after the gate grants what it records
/// and lowers it before giving that back, so a record never exceeds what the gate has granted.
#[derive(Debug, Default)]
struct GateRecords {
    /// Dispatch permits the check tasks hold.
    live_permits: AtomicUsize,
    /// Leases whose fence reported quiescence and that have not been released.
    quiescent_leases: AtomicUsize,
}

impl GateRecords {
    fn permit_acquired(&self) {
        self.live_permits.fetch_add(1, Ordering::SeqCst);
        self.assert_no_permit_overlaps_a_quiescent_lease();
    }

    fn permit_dropping(&self) {
        self.live_permits.fetch_sub(1, Ordering::SeqCst);
    }

    fn fence_completed(&self) {
        self.quiescent_leases.fetch_add(1, Ordering::SeqCst);
        self.assert_no_permit_overlaps_a_quiescent_lease();
    }

    fn lease_releasing(&self) {
        self.quiescent_leases.fetch_sub(1, Ordering::SeqCst);
    }

    fn assert_no_permit_overlaps_a_quiescent_lease(&self) {
        let live_permits = self.live_permits.load(Ordering::SeqCst);
        let quiescent_leases = self.quiescent_leases.load(Ordering::SeqCst);
        assert!(
            live_permits == 0 || quiescent_leases == 0,
            "{live_permits} dispatch permit(s) are live while {quiescent_leases} lease(s) hold a \
             fence that observed quiescence"
        );
    }
}

/// Acquires `dispatches` permits one after another and holds each across a scheduling point.
async fn dispatch(gate: Arc<RelayDispatchGate>, records: Arc<GateRecords>, dispatches: usize) {
    for _ in 0..dispatches {
        nervix_primitives::task::consume_budget().await;
        let permit = gate.acquire_dispatch().await;
        records.permit_acquired();
        nervix_primitives::task::yield_now().await;
        records.assert_no_permit_overlaps_a_quiescent_lease();
        records.permit_dropping();
        drop(permit);
    }
}

/// Engages a far-future fence and releases its lease once `release` arrives.
async fn fence_until_released(
    gate: Arc<RelayDispatchGate>,
    records: Arc<GateRecords>,
    release: oneshot::Receiver<()>,
    deadline: Instant,
) {
    let mut lease = RelayDispatchGateLease::engage(gate, deadline, "shuttle fence");
    assert!(
        lease.wait_quiescent().await,
        "a far-future fence completes once every earlier dispatch drops its permit"
    );
    records.fence_completed();
    release
        .await
        .assured("the closed-gate waiter reports before the check ends");
    records.assert_no_permit_overlaps_a_quiescent_lease();
    records.lease_releasing();
    drop(lease);
}

/// Waits for the gate to close, reports that to the fence holding it, and waits for it to reopen.
async fn observe_close_then_open(gate: Arc<RelayDispatchGate>, closed: oneshot::Sender<()>) {
    gate.wait_closed().await;
    assert!(
        gate.is_engaged(),
        "wait_closed returns only while an engagement holds the gate"
    );
    closed
        .send(())
        .assured("the fence holds its lease until this waiter reports the closed gate");
    gate.wait_open().await;
    assert!(
        !gate.is_engaged(),
        "wait_open returns only once the only engagement has been released"
    );
}

fn dispatch_permits_never_overlap_a_quiescent_lease(deadline: Instant) {
    shuttle::future::block_on(async {
        let gate = Arc::new(RelayDispatchGate::new());
        let records = Arc::new(GateRecords::default());
        let (closed, closed_is_reported) = oneshot::channel();

        let first_dispatcher =
            nervix_primitives::task::spawn(dispatch(gate.clone(), records.clone(), 2));
        let second_dispatcher =
            nervix_primitives::task::spawn(dispatch(gate.clone(), records.clone(), 2));
        let waiter = nervix_primitives::task::spawn(observe_close_then_open(gate.clone(), closed));
        let fence = nervix_primitives::task::spawn(fence_until_released(
            gate.clone(),
            records.clone(),
            closed_is_reported,
            deadline,
        ));

        first_dispatcher
            .await
            .assured("a check task that panics fails the execution before its join returns");
        second_dispatcher
            .await
            .assured("a check task that panics fails the execution before its join returns");
        waiter
            .await
            .assured("a check task that panics fails the execution before its join returns");
        fence
            .await
            .assured("a check task that panics fails the execution before its join returns");

        assert_eq!(
            gate.in_flight_dispatches(),
            0,
            "every permit and rolled-back acquisition returns its dispatch count"
        );
        assert!(!gate.is_engaged(), "the released lease reopens the gate");
    });
}

#[test]
fn shuttle_dispatch_permits_never_overlap_a_quiescent_lease_and_release_frees_every_waiter() {
    let deadline = far_future_deadline(Instant::now());
    explore(move || dispatch_permits_never_overlap_a_quiescent_lease(deadline));
}

/// The signals one of two overlapping fences exchanges with the other.
struct FenceHandshake {
    completed: oneshot::Sender<()>,
    other_completed: oneshot::Receiver<()>,
}

/// Engages a far-future fence and releases its lease only once the other fence has completed too,
/// so both leases are held together in every schedule.
async fn fence_overlapping_another(
    gate: Arc<RelayDispatchGate>,
    records: Arc<GateRecords>,
    handshake: FenceHandshake,
    deadline: Instant,
) {
    let mut lease = RelayDispatchGateLease::engage(gate, deadline, "shuttle overlapping fence");
    assert!(
        lease.wait_quiescent().await,
        "a far-future fence completes once every earlier dispatch drops its permit"
    );
    records.fence_completed();
    handshake
        .completed
        .send(())
        .assured("the other fence waits for this completion before it releases");
    handshake
        .other_completed
        .await
        .assured("the other fence reports its completion before it releases");
    records.assert_no_permit_overlaps_a_quiescent_lease();
    records.lease_releasing();
    drop(lease);
}

fn overlapping_leases_all_release_before_dispatch_resumes(deadline: Instant) {
    shuttle::future::block_on(async {
        let gate = Arc::new(RelayDispatchGate::new());
        let records = Arc::new(GateRecords::default());
        let (first_completed, first_is_completed) = oneshot::channel();
        let (second_completed, second_is_completed) = oneshot::channel();

        let first_dispatcher =
            nervix_primitives::task::spawn(dispatch(gate.clone(), records.clone(), 2));
        let second_dispatcher =
            nervix_primitives::task::spawn(dispatch(gate.clone(), records.clone(), 2));
        let first_fence = nervix_primitives::task::spawn(fence_overlapping_another(
            gate.clone(),
            records.clone(),
            FenceHandshake {
                completed: first_completed,
                other_completed: second_is_completed,
            },
            deadline,
        ));
        let second_fence = nervix_primitives::task::spawn(fence_overlapping_another(
            gate.clone(),
            records.clone(),
            FenceHandshake {
                completed: second_completed,
                other_completed: first_is_completed,
            },
            deadline,
        ));

        first_dispatcher
            .await
            .assured("a check task that panics fails the execution before its join returns");
        second_dispatcher
            .await
            .assured("a check task that panics fails the execution before its join returns");
        first_fence
            .await
            .assured("a check task that panics fails the execution before its join returns");
        second_fence
            .await
            .assured("a check task that panics fails the execution before its join returns");

        assert_eq!(
            gate.in_flight_dispatches(),
            0,
            "every permit and rolled-back acquisition returns its dispatch count"
        );
        assert!(!gate.is_engaged(), "releasing both leases reopens the gate");
    });
}

#[test]
fn shuttle_overlapping_gate_leases_all_release_before_dispatch_resumes() {
    let deadline = far_future_deadline(Instant::now());
    explore(move || overlapping_leases_all_release_before_dispatch_resumes(deadline));
}

/// Marks a task whose gate deadline timeouts the check may fire. Shuttle does not model time, so a
/// timeout fires only once a check triggers it for the task's label.
#[derive(Debug, Clone, Copy)]
struct GateDeadlineMayFire;

fn mark_gate_deadline_may_fire() {
    shuttle::current::set_label_for_task(shuttle::current::me(), GateDeadlineMayFire);
}

async fn expect_expired_fence(mut lease: RelayDispatchGateLease) {
    assert!(
        !lease.wait_quiescent().await,
        "a fence whose deadline has passed never reports quiescence"
    );
}

fn expired_fence_releases_every_waiter_without_reporting_quiescence(expired_deadline: Instant) {
    // Timeout triggers are thread-local rather than per execution, so every execution starts
    // without the trigger an earlier one registered.
    nervix_primitives::time::clear_triggers();
    shuttle::future::block_on(async {
        let gate = Arc::new(RelayDispatchGate::new());
        let earlier_permit = gate.acquire_dispatch().await;
        // Every later comparison finds this deadline reached, so the engagement expires as soon as
        // a gate operation inspects it, and its fence never waits for the earlier permit.
        let lease =
            RelayDispatchGateLease::engage(gate.clone(), expired_deadline, "shuttle expired fence");

        let fence = nervix_primitives::task::spawn(expect_expired_fence(lease));
        let dispatcher = nervix_primitives::task::spawn({
            let gate = gate.clone();
            async move {
                mark_gate_deadline_may_fire();
                let permit = gate.acquire_dispatch().await;
                drop(permit);
            }
        });
        let open_waiter = nervix_primitives::task::spawn({
            let gate = gate.clone();
            async move {
                mark_gate_deadline_may_fire();
                gate.wait_open().await;
            }
        });
        // Whether the waiters' deadline timeouts fire at all is a recorded choice. When they do
        // not, only an expiry that another gate operation observes can free the waiters.
        let deadline = nervix_primitives::task::spawn(async {
            if thread_rng().gen_bool(0.5) {
                nervix_primitives::time::trigger_timeouts(|labels| {
                    labels.get::<GateDeadlineMayFire>().is_some()
                });
            }
        });

        nervix_primitives::task::yield_now().await;
        drop(earlier_permit);

        fence
            .await
            .assured("a check task that panics fails the execution before its join returns");
        dispatcher
            .await
            .assured("a check task that panics fails the execution before its join returns");
        open_waiter
            .await
            .assured("a check task that panics fails the execution before its join returns");
        deadline
            .await
            .assured("a check task that panics fails the execution before its join returns");

        assert_eq!(
            gate.in_flight_dispatches(),
            0,
            "every permit and rolled-back acquisition returns its dispatch count"
        );
        assert!(
            !gate.is_engaged(),
            "the expired engagement reopens the gate"
        );
    });
}

#[test]
fn shuttle_expired_gate_fence_frees_every_waiter_without_reporting_quiescence() {
    let expired_deadline = Instant::now();
    explore(move || {
        expired_fence_releases_every_waiter_without_reporting_quiescence(expired_deadline)
    });
}

fn canceled_dispatch_releases_its_fence_permit(deadline: Instant) {
    shuttle::future::block_on(async {
        let gate = Arc::new(RelayDispatchGate::new());
        let dispatcher = nervix_primitives::task::spawn({
            let gate = gate.clone();
            async move {
                let _permit = gate.acquire_dispatch().await;
                std::future::pending::<()>().await;
            }
        });
        let fence = nervix_primitives::task::spawn({
            let gate = gate.clone();
            async move {
                let mut lease = RelayDispatchGateLease::engage(gate, deadline, "shuttle fence");
                assert!(
                    lease.wait_quiescent().await,
                    "canceling a dispatch returns its permit to a far-future fence"
                );
            }
        });

        nervix_primitives::task::yield_now().await;
        dispatcher.abort();
        let Err(nervix_primitives::task::Cancelled) = dispatcher.await else {
            panic!("a dispatch that holds its permit forever completes only by cancellation");
        };
        fence
            .await
            .assured("a check task that panics fails the execution before its join returns");

        assert_eq!(
            gate.in_flight_dispatches(),
            0,
            "a canceled dispatch returns its permit and any rolled-back acquisition"
        );
        assert!(!gate.is_engaged(), "the dropped lease reopens the gate");
    });
}

#[test]
fn shuttle_canceled_dispatch_returns_its_permit_to_the_gate_fence() {
    let deadline = far_future_deadline(Instant::now());
    explore(move || canceled_dispatch_releases_its_fence_permit(deadline));
}

/// The wake-ups a future receives from other tasks, as distinct from the ones it schedules for
/// itself while it is being polled.
#[derive(Debug, Default)]
struct WakeRecord {
    polling: AtomicBool,
    external_wakes: AtomicUsize,
}

impl WakeRecord {
    fn external_wakes(&self) -> usize {
        self.external_wakes.load(Ordering::SeqCst)
    }
}

/// The waker a recorded future is polled with. `std::task::Wake` takes the standard `Arc`.
struct RecordingWaker {
    record: StdArc<WakeRecord>,
    task: Waker,
}

impl Wake for RecordingWaker {
    fn wake(self: StdArc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &StdArc<Self>) {
        if !self.record.polling.load(Ordering::SeqCst) {
            self.record.external_wakes.fetch_add(1, Ordering::SeqCst);
        }
        self.task.wake_by_ref();
    }
}

/// Polls `future` to completion and records every wake-up another task delivers to it.
async fn record_wakes<F: Future>(future: F, record: StdArc<WakeRecord>) -> F::Output {
    let mut future = std::pin::pin!(future);
    std::future::poll_fn(|context| {
        let waker = Waker::from(StdArc::new(RecordingWaker {
            record: record.clone(),
            task: context.waker().clone(),
        }));
        let mut recording = Context::from_waker(&waker);
        record.polling.store(true, Ordering::SeqCst);
        let poll = future.as_mut().poll(&mut recording);
        record.polling.store(false, Ordering::SeqCst);
        poll
    })
    .await
}

async fn dispatch_once(gate: Arc<RelayDispatchGate>) {
    let permit = gate.acquire_dispatch().await;
    drop(permit);
}

fn dispatches_parked_behind_a_lease_wake_only_on_its_release(deadline: Instant) {
    const LEASE_HOLD_YIELDS: usize = 4;

    shuttle::future::block_on(async {
        let gate = Arc::new(RelayDispatchGate::new());
        let mut lease = RelayDispatchGateLease::engage(gate.clone(), deadline, "shuttle fence");
        assert!(
            lease.wait_quiescent().await,
            "no dispatch holds a permit before the check starts"
        );

        let first_wakes = StdArc::new(WakeRecord::default());
        let second_wakes = StdArc::new(WakeRecord::default());
        let first_dispatcher = nervix_primitives::task::spawn(record_wakes(
            dispatch_once(gate.clone()),
            first_wakes.clone(),
        ));
        let second_dispatcher = nervix_primitives::task::spawn(record_wakes(
            dispatch_once(gate.clone()),
            second_wakes.clone(),
        ));

        for _ in 0..LEASE_HOLD_YIELDS {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
        drop(lease);

        first_dispatcher
            .await
            .assured("a check task that panics fails the execution before its join returns");
        second_dispatcher
            .await
            .assured("a check task that panics fails the execution before its join returns");

        // Nothing but the release changes the gate after the dispatches start, so a dispatch that
        // parked behind the lease has exactly one reason to wake.
        assert!(
            first_wakes.external_wakes() <= 1,
            "a dispatch parked behind a held lease was woken {} times, not only by the release",
            first_wakes.external_wakes()
        );
        assert!(
            second_wakes.external_wakes() <= 1,
            "a dispatch parked behind a held lease was woken {} times, not only by the release",
            second_wakes.external_wakes()
        );
        assert_eq!(
            gate.in_flight_dispatches(),
            0,
            "every permit and rolled-back acquisition returns its dispatch count"
        );
    });
}

#[test]
fn shuttle_dispatches_parked_behind_a_lease_wake_only_on_its_release() {
    let deadline = far_future_deadline(Instant::now());
    explore(move || dispatches_parked_behind_a_lease_wake_only_on_its_release(deadline));
}

/// Waits until the gate lets reads of the relay's state go on, which it must never do while
/// `state_changes_hands`.
async fn read_state_once(gate: Arc<RelayDispatchGate>, state_changes_hands: Arc<AtomicBool>) {
    gate.wait_state_reads_open().await;
    assert!(
        !state_changes_hands.load(Ordering::SeqCst),
        "a read of the state goes on only once the state has changed hands"
    );
}

fn holds_of_a_relay_and_of_its_state_end_apart(deadline: Instant) {
    shuttle::future::block_on(async {
        let gate = Arc::new(RelayDispatchGate::new());
        let mut first_swap = RelayDispatchGateLease::engage(gate.clone(), deadline, "first swap");
        assert!(
            first_swap.wait_quiescent().await,
            "no dispatch holds a permit before the check starts"
        );
        let state_changes_hands = Arc::new(AtomicBool::new(true));
        let state = RelayDispatchGateLease::engage_state_reads(gate.clone(), "shuttle state");

        let reader = nervix_primitives::task::spawn(read_state_once(
            gate.clone(),
            state_changes_hands.clone(),
        ));
        let dispatcher = nervix_primitives::task::spawn(dispatch_once(gate.clone()));
        let open_waiter = nervix_primitives::task::spawn({
            let gate = gate.clone();
            async move { gate.wait_open().await }
        });
        nervix_primitives::task::yield_now().await;

        // The state is still held as these two finish, so nothing but the end of the swap's hold
        // lets them go on. That end wakes the reader as well, which has to wait again.
        drop(first_swap);
        dispatcher
            .await
            .assured("a check task that panics fails the execution before its join returns");
        open_waiter
            .await
            .assured("a check task that panics fails the execution before its join returns");

        // The other way round: the relay is held again, and only the hold of its state ends.
        let mut second_swap = RelayDispatchGateLease::engage(gate.clone(), deadline, "second swap");
        assert!(
            second_swap.wait_quiescent().await,
            "the only dispatch of the check dropped its permit"
        );
        state_changes_hands.store(false, Ordering::SeqCst);
        drop(state);
        reader
            .await
            .assured("a check task that panics fails the execution before its join returns");
        assert!(gate.is_engaged(), "the second swap still holds producers");
        drop(second_swap);
        assert_eq!(
            gate.in_flight_dispatches(),
            0,
            "every permit and rolled-back acquisition returns its dispatch count"
        );
    });
}

/// A swap holds a relay and reads of the state the relay keeps for different lengths of time. The
/// end of either hold frees whoever it kept waiting, though the other one lasts, and lets nobody
/// past the other one.
#[test]
fn shuttle_a_hold_of_a_relay_and_one_of_its_state_each_free_only_their_own_waiters() {
    let deadline = far_future_deadline(Instant::now());
    explore(move || holds_of_a_relay_and_of_its_state_end_apart(deadline));
}
