//! Entity gate holds and one node's quiesce accounting, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The fencing, admission, counter and waiter invariants an entity gate hold and the
//!   node quiesce counters are held to while work is admitted, parked, resumed and released.
//! - **Depends on.** The entity gate types, the relay dispatch gate, and the model harness's
//!   Shuttle runner.
//! - **Must not know.** What an entity is, what a relay carries, or what a work item does.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

// Unmodeled atomics are not Shuttle scheduling points, so each record below changes in the same
// scheduling step as the operation it records. The counters under test are Shuttle's atomics, so a
// check reads them while another task is between two of its own adjustments.
use std::{num::NonZeroUsize, time::Duration};

use ahash::RandomState;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::{EntityDrainRequest, EntityDrainStep, EntityGatePurpose, RoutedReader};
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::{
    AckMode, ClusterNodeName, CoordinationIdentity, DomainName, DomainNodeRef, DomainNodeUnitRef,
    EntityGateTargets, GateOperation, ModelKind, ModelName, MoveId, MoveStep, NodeRef, NodeUnitRef,
    ParseAsType, RelayName, Unit,
};
use nervix_primitives::{
    collections::DashMap,
    sync::{Arc, StdArc, mpsc, oneshot},
    time::Instant,
    unmodeled::sync::atomic::{AtomicBool, AtomicUsize, Ordering},
};
use nonzero_ext::nonzero;

use super::{
    AckRootTracker, AckSet, BranchQuiesceDepths, BranchQuiesceGauges, DomainAlterations,
    EntityAlterHold, EntityGateHold, EntityGateOperation, EntityGateOperationError,
    EntityGateScope, NodeQuiesceCounters, NodeQuiesceInputs, NodeQuiesceWorkGuard,
    OutputBufferQuiesceGauge, OwnershipHandoffFreezeState, OwnershipHandoffFreezeWatch,
    ReadersOnlyRelay, RelayBoundaryFanout, RelayBoundaryServices, RelayDispatchGate,
    RelayDispatchGateLease, RelayRuntimeFanIn, RelayTransit, Runtime,
};
use crate::runtime::{
    DomainRoutingSnapshot,
    handoff_releases::HandoffReleases,
    relay_sending::Reached,
    relay_transit::RelayTransitStay,
    test_fixtures::{
        RoutedTestBatch, install_test_domain_execution, quiesce_test_batch, test_event_relays,
        test_junction, test_reader, test_services_of, valued_batch,
    },
};

const RANDOM_ITERATIONS: usize = 1_000;
const PCT_ITERATIONS: usize = 1_000;
const PCT_DEPTH: usize = 3;

const CHECK_TASK_JOINS: &str =
    "a check task that panics fails the execution before its join returns";

/// Relays one entity gate hold fences together.
const FENCED_RELAYS: usize = 2;
/// Batches one intake task publishes into its relay.
const PUBLISHED_BATCHES: usize = 2;
/// Reads the drain observer takes of the node's counters while one work item is live.
const DRAIN_OBSERVATIONS: usize = 3;
/// Reads the gauge observer takes of the node's counters while the gauges are still adjusting them.
const GAUGE_OBSERVATIONS: usize = 3;
/// Rounds the parking work item spends waiting for and resuming from materialized state.
const MATERIALIZED_ROUNDS: usize = 2;
/// Batches the output-buffer gauge holds at once at the deepest point of its sequence.
const DEEPEST_BUFFERED_BATCHES: usize = 2;
/// The deepest total the branch gauge check publishes across its three depths at once.
const DEEPEST_PUBLISHED_DEPTHS: usize = 3;
/// One work item counts once in the total its node holds, parked or admitted.
const DEEPEST_WORK_ITEM_COUNTS: usize = 1;
/// Everything the gauge check holds at once. A larger reading means a withdrawal took one count
/// below zero and wrapped.
const MOST_WORK_THE_GAUGE_CHECK_HOLDS: usize =
    DEEPEST_BUFFERED_BATCHES + DEEPEST_PUBLISHED_DEPTHS + DEEPEST_WORK_ITEM_COUNTS;
/// Waiters that ask one entity gate operation for its outcome.
const ENGAGEMENT_WAITERS: usize = 2;
/// Tasks that try to take one entity gate operation's hold away for release.
const RELEASING_TASKS: usize = 2;
/// Tasks waiting for an ownership handoff to lift the freeze it raised on their entity.
const FREEZE_WAITERS: usize = 2;

/// Explores `invariant` under Shuttle's random scheduler and then under its PCT scheduler.
fn explore<F>(invariant: F)
where
    F: Fn() + Clone + Send + Sync + 'static,
{
    check_random(invariant.clone(), RANDOM_ITERATIONS);
    check_pct(invariant, PCT_ITERATIONS, PCT_DEPTH);
}

#[test]
fn shuttle_alteration_release_wakes_two_waiters_and_grants_one_guard_at_a_time() {
    explore(|| {
        nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("the modeled runtime needs no external resources")
            .block_on(async {
                let domain = DomainName::parse("backup").assured("the fixture domain is valid");
                let alterations = DomainAlterations::default();
                let owner = alterations
                    .try_begin(&domain)
                    .assured("the first operation holds the guard");
                let entered = Arc::new(AtomicBool::new(false));
                let waiter = |alterations: DomainAlterations,
                              domain: DomainName,
                              entered: Arc<AtomicBool>,
                              subscribed: oneshot::Sender<()>| {
                    nervix_primitives::task::spawn(async move {
                        let mut first_release =
                            std::pin::pin!(alterations.wait_for_release(&domain));
                        assert!(futures_util::poll!(first_release.as_mut()).is_pending());
                        subscribed
                            .send(())
                            .assured("the holder waits for both subscriptions");
                        first_release.await;
                        let guard = loop {
                            nervix_primitives::task::consume_budget().await;
                            if let Some(guard) = alterations.try_begin(&domain) {
                                break guard;
                            }
                            alterations.wait_for_release(&domain).await;
                        };
                        assert!(
                            !entered.swap(true, Ordering::SeqCst),
                            "only one guard is live for the domain"
                        );
                        nervix_primitives::task::yield_now().await;
                        entered.store(false, Ordering::SeqCst);
                        drop(guard);
                    })
                };
                let (first_subscribed, first_ready) = oneshot::channel();
                let (second_subscribed, second_ready) = oneshot::channel();
                let first = waiter(
                    alterations.clone(),
                    domain.clone(),
                    entered.clone(),
                    first_subscribed,
                );
                let second = waiter(
                    alterations.clone(),
                    domain.clone(),
                    entered.clone(),
                    second_subscribed,
                );
                first_ready.await.assured("the first waiter registered");
                second_ready.await.assured("the second waiter registered");
                assert!(!entered.load(Ordering::SeqCst));
                drop(owner);
                first.await.assured(CHECK_TASK_JOINS);
                second.await.assured(CHECK_TASK_JOINS);
                assert!(!alterations.is_active(&domain));
            });
    });
}

#[test]
fn shuttle_cancelling_an_alteration_release_wait_removes_its_receiver() {
    explore(|| {
        nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("the modeled runtime needs no external resources")
            .block_on(async {
                let domain = DomainName::parse("backup").assured("the fixture domain is valid");
                let alterations = DomainAlterations::default();
                let guard = alterations
                    .try_begin(&domain)
                    .assured("the first operation holds the guard");
                let (subscribed, observing) = oneshot::channel();
                let observed = alterations.clone();
                let observed_domain = domain.clone();
                let waiter = nervix_primitives::task::spawn(async move {
                    let mut waiting = std::pin::pin!(observed.wait_for_release(&observed_domain));
                    assert!(futures_util::poll!(waiting.as_mut()).is_pending());
                    subscribed
                        .send(())
                        .assured("the caller waits for registration");
                    waiting.await;
                });
                observing
                    .await
                    .assured("the task registered before cancellation");
                waiter.abort();
                assert!(waiter.await.is_err());
                let active = alterations
                    .active
                    .get(&domain)
                    .assured("the holder still has its guard");
                assert_eq!(
                    active
                        .released
                        .as_ref()
                        .assured("the first wait creates the channel")
                        .receiver_count(),
                    0
                );
                drop(active);
                drop(guard);
                assert!(!alterations.is_active(&domain));
            });
    });
}

/// A fence deadline no check outlives, so only a release ends an engagement.
fn far_future_deadline(anchor: Instant) -> Instant {
    anchor
        .checked_add(Duration::from_secs(86_400))
        .assured("the monotonic clock represents one day past the check's anchor")
}

fn relay_gates(count: usize) -> Vec<Arc<RelayDispatchGate>> {
    (0..count)
        .map(|_| Arc::new(RelayDispatchGate::new()))
        .collect()
}

/// Engages one hold over every relay gate, with no branch-scoped gate of its own.
fn engage(gates: &[Arc<RelayDispatchGate>], reason: &str, deadline: Instant) -> EntityGateHold {
    EntityGateHold {
        gates: gates
            .iter()
            .map(|gate| RelayDispatchGateLease::engage(gate.clone(), deadline, reason))
            .collect(),
        branch_gates: Vec::new(),
    }
}

/// What the intake tasks and the hold report to each other about one execution.
#[derive(Debug, Default)]
struct HoldRecords {
    /// Raised once a hold's fence reports quiescence and lowered before that hold is released.
    quiescent: AtomicBool,
    /// Fences that reported quiescence across the whole execution.
    completed_fences: AtomicUsize,
}

impl HoldRecords {
    fn fence_completed(&self) {
        self.completed_fences.fetch_add(1, Ordering::SeqCst);
        self.quiescent.store(true, Ordering::SeqCst);
    }

    fn releasing(&self) {
        self.quiescent.store(false, Ordering::SeqCst);
    }

    /// Records that a relay the hold fences granted a dispatch and admitted one work item.
    fn work_admitted(&self) {
        assert!(
            !self.quiescent.load(Ordering::SeqCst),
            "a hold whose fence reported quiescence admitted new work into its relay"
        );
    }
}

/// Publishes `batches` into `gate`, admitting each as node work the way a relay boundary does.
async fn publish_batches(
    gate: Arc<RelayDispatchGate>,
    counters: Arc<NodeQuiesceCounters>,
    records: StdArc<HoldRecords>,
    batches: usize,
) {
    for _ in 0..batches {
        nervix_primitives::task::consume_budget().await;
        let permit = gate.acquire_dispatch().await;
        records.work_admitted();
        let mut work = NodeQuiesceWorkGuard::begin(counters.clone());
        records.work_admitted();
        drop(permit);
        nervix_primitives::task::yield_now().await;
        work.park_for_required_materialized_state();
        nervix_primitives::task::yield_now().await;
        work.resume_from_required_materialized_state();
        drop(work);
    }
}

/// Holds every relay gate until `release` arrives, then engages a second hold and releases it.
async fn hold_twice(
    gates: Vec<Arc<RelayDispatchGate>>,
    records: StdArc<HoldRecords>,
    quiescent: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
    deadline: Instant,
) {
    let mut first = engage(&gates, "shuttle entity hold", deadline);
    assert!(
        first.wait_quiescent().await,
        "a far-future fence completes once every earlier dispatch drops its permit"
    );
    records.fence_completed();
    quiescent
        .send(())
        .assured("the observer waits for the first hold to report quiescence");
    release
        .await
        .assured("the observer releases the first hold before joining");
    records.releasing();
    first.release();

    let mut second = engage(&gates, "shuttle entity re-engagement", deadline);
    assert!(
        second.wait_quiescent().await,
        "a hold re-engaged after a release fences the same relays again"
    );
    records.fence_completed();
    records.releasing();
    drop(second);
}

fn a_hold_fences_every_relay_it_names(deadline: Instant) {
    shuttle::future::block_on(async {
        let gates = relay_gates(FENCED_RELAYS);
        let counters = Arc::new(NodeQuiesceCounters::default());
        let records = StdArc::new(HoldRecords::default());
        let (quiescent, first_hold_is_quiescent) = oneshot::channel();
        let (release, first_hold_is_released) = oneshot::channel();

        let intakes = gates
            .iter()
            .map(|gate| {
                nervix_primitives::task::spawn(publish_batches(
                    gate.clone(),
                    counters.clone(),
                    records.clone(),
                    PUBLISHED_BATCHES,
                ))
            })
            .collect::<Vec<_>>();
        let holder = nervix_primitives::task::spawn(hold_twice(
            gates.clone(),
            records.clone(),
            quiescent,
            first_hold_is_released,
            deadline,
        ));

        first_hold_is_quiescent
            .await
            .assured("the hold reports quiescence before it waits for its release");
        for gate in &gates {
            assert!(
                gate.is_closed(),
                "every relay the quiescent hold names stays closed until it is released"
            );
        }
        // Parking and resuming move a work item between the counts without admitting one, so the
        // total this node holds is what a quiescent hold keeps from rising.
        let mut outstanding = counters.outstanding_work();
        for _ in 0..DRAIN_OBSERVATIONS {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
            let still_outstanding = counters.outstanding_work();
            assert!(
                still_outstanding <= outstanding,
                "a quiescent hold let its node take in work: {outstanding} rose to \
                 {still_outstanding}"
            );
            outstanding = still_outstanding;
        }
        release
            .send(())
            .assured("the hold waits for this release before re-engaging");

        for intake in intakes {
            nervix_primitives::task::consume_budget().await;
            intake.await.assured(CHECK_TASK_JOINS);
        }
        holder.await.assured(CHECK_TASK_JOINS);

        assert_eq!(
            records.completed_fences.load(Ordering::SeqCst),
            2,
            "the hold fences its relays once before its release and once after it re-engages"
        );
        for gate in &gates {
            assert!(
                !gate.is_closed(),
                "the released and dropped holds reopen every relay they fenced"
            );
            assert_eq!(
                gate.in_flight_dispatches(),
                0,
                "every permit and rolled-back acquisition returns its dispatch count"
            );
        }
        assert_eq!(
            counters.outstanding_work(),
            0,
            "every admitted work item withdrew its count"
        );
        assert_eq!(
            counters.admitted_work(),
            0,
            "every admitted work item withdrew its count"
        );
    });
}

#[test]
fn shuttle_an_entity_gate_hold_fences_every_relay_and_admits_no_work_until_it_is_released() {
    let deadline = far_future_deadline(Instant::now());
    explore(move || a_hold_fences_every_relay_it_names(deadline));
}

/// Holds one work item across a park and resume for as long as the drain observer is reading.
async fn park_and_resume(
    counters: Arc<NodeQuiesceCounters>,
    admitted: oneshot::Sender<()>,
    observed: oneshot::Receiver<()>,
) {
    let mut work = NodeQuiesceWorkGuard::begin(counters);
    admitted
        .send(())
        .assured("the drain observer waits for this work item to be admitted");
    for _ in 0..MATERIALIZED_ROUNDS {
        nervix_primitives::task::consume_budget().await;
        work.park_for_required_materialized_state();
        nervix_primitives::task::yield_now().await;
        work.resume_from_required_materialized_state();
    }
    observed
        .await
        .assured("the drain observer finishes its reads before this work item is released");
    drop(work);
}

/// Reads the node's counters the way a drain does while one work item is known to be live.
async fn observe_drain(
    counters: Arc<NodeQuiesceCounters>,
    admitted: oneshot::Receiver<()>,
    observed: oneshot::Sender<()>,
) {
    admitted
        .await
        .assured("the parking work item reports its admission before this observer reads");
    for _ in 0..DRAIN_OBSERVATIONS {
        nervix_primitives::task::consume_budget().await;
        assert_ne!(
            counters.outstanding_work(),
            0,
            "a node still holding one admitted work item reported that it holds none"
        );
        nervix_primitives::task::yield_now().await;
    }
    observed
        .send(())
        .assured("the parking work item waits for this observer before it is released");
}

fn a_parked_work_item_is_never_missing_from_the_counters() {
    shuttle::future::block_on(async {
        let counters = Arc::new(NodeQuiesceCounters::default());
        let (admitted, work_is_admitted) = oneshot::channel();
        let (observed, drain_is_observed) = oneshot::channel();

        let parking = nervix_primitives::task::spawn(park_and_resume(
            counters.clone(),
            admitted,
            drain_is_observed,
        ));
        let observer = nervix_primitives::task::spawn(observe_drain(
            counters.clone(),
            work_is_admitted,
            observed,
        ));

        parking.await.assured(CHECK_TASK_JOINS);
        observer.await.assured(CHECK_TASK_JOINS);

        assert_eq!(
            counters.outstanding_work(),
            0,
            "the released work item withdrew its count"
        );
        assert_eq!(
            counters.admitted_work(),
            0,
            "the released work item withdrew its count"
        );
    });
}

#[test]
fn shuttle_a_work_item_parked_for_materialized_state_is_never_missing_from_a_drain() {
    explore(a_parked_work_item_is_never_missing_from_the_counters);
}

/// Fills and empties one task's output buffers, then withdraws what it still holds by dropping.
async fn buffer_output_batches(counters: Arc<NodeQuiesceCounters>) {
    let mut gauge = OutputBufferQuiesceGauge::new(counters);
    gauge.add_batch();
    nervix_primitives::task::yield_now().await;
    gauge.add_batch();
    nervix_primitives::task::yield_now().await;
    gauge.remove_batches(1);
    nervix_primitives::task::yield_now().await;
    gauge.add_batch();
    nervix_primitives::task::yield_now().await;
    gauge.remove_batches(2);
    nervix_primitives::task::yield_now().await;
    gauge.add_batch();
    drop(gauge);
}

/// Publishes one processor's depths the way a branch task republishes them after every step.
async fn republish_branch_depths(counters: Arc<NodeQuiesceCounters>) {
    let mut gauges = BranchQuiesceGauges::new(counters);
    for depths in [
        BranchQuiesceDepths {
            collected_inputs: 2,
            pending_materialized: 0,
            output_buffers: 0,
            held_rows: 0,
            unflushed_guest: false,
            waiting_record: true,
        },
        BranchQuiesceDepths {
            collected_inputs: 1,
            pending_materialized: 1,
            output_buffers: 1,
            held_rows: 0,
            unflushed_guest: true,
            waiting_record: true,
        },
        BranchQuiesceDepths {
            collected_inputs: 0,
            pending_materialized: 0,
            output_buffers: 2,
            held_rows: 0,
            unflushed_guest: false,
            waiting_record: false,
        },
    ] {
        nervix_primitives::task::consume_budget().await;
        gauges.publish(depths);
        nervix_primitives::task::yield_now().await;
    }
    drop(gauges);
}

/// Runs one work item through a park, a resume and its release beside the two gauges.
async fn admit_and_park_once(counters: Arc<NodeQuiesceCounters>) {
    let mut work = NodeQuiesceWorkGuard::begin(counters);
    nervix_primitives::task::yield_now().await;
    work.park_for_required_materialized_state();
    nervix_primitives::task::yield_now().await;
    work.resume_from_required_materialized_state();
    nervix_primitives::task::yield_now().await;
    drop(work);
}

/// Reads the node's counters while the gauges and the work item are still adjusting them.
async fn observe_gauge_bounds(counters: Arc<NodeQuiesceCounters>) {
    for _ in 0..GAUGE_OBSERVATIONS {
        nervix_primitives::task::consume_budget().await;
        assert!(
            counters.outstanding_work() <= MOST_WORK_THE_GAUGE_CHECK_HOLDS,
            "a withdrawn count fell below zero and wrapped"
        );
        nervix_primitives::task::yield_now().await;
    }
}

fn every_gauge_withdraws_exactly_what_it_contributed() {
    shuttle::future::block_on(async {
        let counters = Arc::new(NodeQuiesceCounters::default());

        let buffering = nervix_primitives::task::spawn(buffer_output_batches(counters.clone()));
        let republishing =
            nervix_primitives::task::spawn(republish_branch_depths(counters.clone()));
        let admitting = nervix_primitives::task::spawn(admit_and_park_once(counters.clone()));
        let observer = nervix_primitives::task::spawn(observe_gauge_bounds(counters.clone()));

        buffering.await.assured(CHECK_TASK_JOINS);
        republishing.await.assured(CHECK_TASK_JOINS);
        admitting.await.assured(CHECK_TASK_JOINS);
        observer.await.assured(CHECK_TASK_JOINS);

        assert_eq!(
            counters.outstanding_work(),
            0,
            "every buffered batch, published depth and work item withdrew its count"
        );
        assert_eq!(
            counters.admitted_work(),
            0,
            "every buffered batch, published depth and work item withdrew its count"
        );
        assert_eq!(
            counters.outstanding_work_for(EntityGatePurpose::OwnershipHandoff),
            0,
            "an ownership handoff sees no work left once every count has been withdrawn"
        );
        assert!(
            !counters.holds_waiting_record(),
            "every depth published with a waiting record was replaced or withdrawn"
        );
    });
}

#[test]
fn shuttle_every_node_quiesce_gauge_withdraws_exactly_what_it_contributed() {
    explore(every_gauge_withdraws_exactly_what_it_contributed);
}

fn coordination() -> GateOperation {
    GateOperation::Coordination(CoordinationIdentity::new(
        ClusterNodeName::parse("coordinator-a").assured("the check names a valid cluster node"),
        7,
        11,
    ))
}

/// The identity of a drain question, apart from the hold it asks about.
fn question_identity() -> CoordinationIdentity {
    CoordinationIdentity::new(
        ClusterNodeName::parse("coordinator-a").assured("the check names a valid cluster node"),
        7,
        99,
    )
}

fn scope(domain: &DomainName, relay: &RelayName) -> EntityGateScope {
    EntityGateScope::new(
        domain,
        std::slice::from_ref(relay),
        &nervix_models::EntityGateTargets::Entities(vec![NodeRef {
            kind: ModelKind::Relay,
            identifier: ModelName::from(relay),
        }]),
        EntityGatePurpose::ModelAlteration,
    )
}

/// What the waiters and takers of one entity gate operation report about its outcome.
#[derive(Debug, Default)]
struct OperationRecords {
    /// Waiters that observed the completed engagement.
    held: AtomicUsize,
    /// Waiters that woke without a hold: the engagement failed, or its hold had already been
    /// taken for release.
    released: AtomicUsize,
    /// Tasks that took the hold away and released it.
    takers: AtomicUsize,
}

async fn wait_for_engagement(
    operation: Arc<EntityGateOperation>,
    records: StdArc<OperationRecords>,
) {
    match operation.wait_until_held().await {
        Ok(()) => {
            records.held.fetch_add(1, Ordering::SeqCst);
        }
        Err(report) => {
            assert!(
                matches!(report.current_context(), EntityGateOperationError::Released),
                "a completed engagement only ever becomes released: {report:?}"
            );
            records.released.fetch_add(1, Ordering::SeqCst);
        }
    }
}

async fn take_and_release(operation: Arc<EntityGateOperation>, records: StdArc<OperationRecords>) {
    let Some(hold) = operation.take_hold().await else {
        return;
    };
    records.takers.fetch_add(1, Ordering::SeqCst);
    hold.gates.release();
}

fn one_engagement_wakes_every_waiter_and_is_taken_once(deadline: Instant) {
    shuttle::future::block_on(async {
        let domain = DomainName::parse("default").assured("the check names a valid domain");
        let relay = RelayName::parse("events").assured("the check names a valid relay");
        let gate = Arc::new(RelayDispatchGate::new());
        let operation = Arc::new(EntityGateOperation::new(scope(&domain, &relay), deadline));
        let records = StdArc::new(OperationRecords::default());

        let waiters = (0..ENGAGEMENT_WAITERS)
            .map(|_| {
                nervix_primitives::task::spawn(wait_for_engagement(
                    operation.clone(),
                    records.clone(),
                ))
            })
            .collect::<Vec<_>>();
        let releasers = (0..RELEASING_TASKS)
            .map(|_| {
                nervix_primitives::task::spawn(take_and_release(operation.clone(), records.clone()))
            })
            .collect::<Vec<_>>();

        let engaging = operation.clone();
        let engaged_gate = gate.clone();
        let engagement = nervix_primitives::task::spawn(async move {
            nervix_primitives::task::yield_now().await;
            engaging.complete(EntityAlterHold {
                held_for: coordination(),
                gates: engage(
                    std::slice::from_ref(&engaged_gate),
                    "shuttle engagement",
                    deadline,
                ),
                targets: EntityGateTargets::default(),
                purpose: EntityGatePurpose::ModelAlteration,
                quiesced_ingestors: Vec::new(),
            });
        });

        engagement.await.assured(CHECK_TASK_JOINS);
        for waiter in waiters {
            nervix_primitives::task::consume_budget().await;
            waiter.await.assured(CHECK_TASK_JOINS);
        }
        for releaser in releasers {
            nervix_primitives::task::consume_budget().await;
            releaser.await.assured(CHECK_TASK_JOINS);
        }

        assert_eq!(
            records.takers.load(Ordering::SeqCst),
            1,
            "exactly one release takes a completed engagement's hold"
        );
        let held = records.held.load(Ordering::SeqCst);
        let released = records.released.load(Ordering::SeqCst);
        assert_eq!(
            held.checked_add(released)
                .assured("both counts total the waiters this check spawned"),
            ENGAGEMENT_WAITERS,
            "every waiter wakes with an outcome once the engagement completes and is taken"
        );
        assert!(
            !operation.is_held(),
            "an operation whose hold was taken no longer reports it"
        );
        assert!(
            !gate.is_closed(),
            "releasing the taken hold reopens the relay its engagement fenced"
        );
    });
}

#[test]
fn shuttle_every_engagement_waiter_wakes_and_exactly_one_release_takes_the_hold() {
    let deadline = far_future_deadline(Instant::now());
    explore(move || one_engagement_wakes_every_waiter_and_is_taken_once(deadline));
}

/// Acquires and drops one dispatch permit, which the engaged hold parks until it is dropped.
async fn dispatch_once(gate: Arc<RelayDispatchGate>) {
    nervix_primitives::task::consume_budget().await;
    let permit = gate.acquire_dispatch().await;
    nervix_primitives::task::yield_now().await;
    drop(permit);
}

fn a_hold_dropped_before_its_fence_completes_reopens_every_relay(deadline: Instant) {
    shuttle::future::block_on(async {
        let gates = relay_gates(FENCED_RELAYS);
        let dispatchers = gates
            .iter()
            .map(|gate| nervix_primitives::task::spawn(dispatch_once(gate.clone())))
            .collect::<Vec<_>>();

        let dropping = gates.clone();
        let holder = nervix_primitives::task::spawn(async move {
            let hold = engage(&dropping, "shuttle abandoned hold", deadline);
            nervix_primitives::task::yield_now().await;
            drop(hold);
        });

        holder.await.assured(CHECK_TASK_JOINS);
        for dispatcher in dispatchers {
            nervix_primitives::task::consume_budget().await;
            dispatcher.await.assured(CHECK_TASK_JOINS);
        }

        for gate in &gates {
            assert!(
                !gate.is_closed(),
                "a hold dropped before its fence completed still reopens every relay it engaged"
            );
            assert_eq!(
                gate.in_flight_dispatches(),
                0,
                "every permit and rolled-back acquisition returns its dispatch count"
            );
        }
    });
}

#[test]
fn shuttle_a_hold_dropped_before_its_fence_completes_reopens_every_relay_it_engaged() {
    let deadline = far_future_deadline(Instant::now());
    explore(move || a_hold_dropped_before_its_fence_completes_reopens_every_relay(deadline));
}

fn one_failed_engagement_wakes_every_waiter_with_its_failure() {
    shuttle::future::block_on(async {
        let domain = DomainName::parse("default").assured("the check names a valid domain");
        let relay = RelayName::parse("events").assured("the check names a valid relay");
        let operation = Arc::new(EntityGateOperation::new(
            scope(&domain, &relay),
            far_future_deadline(Instant::now()),
        ));
        let records = StdArc::new(OperationRecords::default());

        let waiters = (0..ENGAGEMENT_WAITERS)
            .map(|_| {
                let operation = operation.clone();
                let records = records.clone();
                nervix_primitives::task::spawn(async move {
                    let Err(report) = operation.wait_until_held().await else {
                        panic!("a failed engagement never reports a hold");
                    };
                    assert!(
                        matches!(
                            report.current_context(),
                            EntityGateOperationError::RelayFenceDeadline { .. }
                        ),
                        "a waiter reports the failure the engagement recorded: {report:?}"
                    );
                    records.released.fetch_add(1, Ordering::SeqCst);
                })
            })
            .collect::<Vec<_>>();
        let releasers = (0..RELEASING_TASKS)
            .map(|_| {
                nervix_primitives::task::spawn(take_and_release(operation.clone(), records.clone()))
            })
            .collect::<Vec<_>>();

        let failing = operation.clone();
        let failing_domain = domain.clone();
        let engagement = nervix_primitives::task::spawn(async move {
            nervix_primitives::task::yield_now().await;
            failing.fail(EntityGateOperationError::RelayFenceDeadline {
                domain: failing_domain,
            });
        });

        engagement.await.assured(CHECK_TASK_JOINS);
        for waiter in waiters {
            nervix_primitives::task::consume_budget().await;
            waiter.await.assured(CHECK_TASK_JOINS);
        }
        for releaser in releasers {
            nervix_primitives::task::consume_budget().await;
            releaser.await.assured(CHECK_TASK_JOINS);
        }

        assert_eq!(
            records.released.load(Ordering::SeqCst),
            ENGAGEMENT_WAITERS,
            "every waiter wakes with the failure once the engagement records it"
        );
        assert_eq!(
            records.takers.load(Ordering::SeqCst),
            0,
            "a failed engagement has no hold to take"
        );
        assert!(
            !operation.is_held(),
            "a failed engagement never reports a hold"
        );
    });
}

#[test]
fn shuttle_a_failed_engagement_wakes_every_waiter_with_its_failure() {
    explore(one_failed_engagement_wakes_every_waiter_with_its_failure);
}

/// Waits the way a branch task does: register for the next change, then read the freeze.
///
/// A release that notified before it lifted the freeze would wake this wait into a reread that
/// still sees the entity frozen, and the wait it registers next has nothing left to wake it.
async fn wait_until_thawed(watch: Arc<OwnershipHandoffFreezeWatch>) {
    watch.thawed().await;
}

fn releasing_an_ownership_handoff_wakes_every_frozen_waiter(deadline: Instant) {
    shuttle::future::block_on(async {
        let domain = DomainName::parse("default").assured("the check names a valid domain");
        let relay = RelayName::parse("events").assured("the check names a valid relay");
        let entity = NodeRef {
            kind: ModelKind::Relay,
            identifier: ModelName::from(&relay),
        };
        let key = DomainNodeUnitRef::single(DomainNodeRef::node_in(
            domain.clone(),
            entity.kind,
            entity.identifier.clone(),
        ));
        let frozen_entities: Arc<
            DashMap<DomainNodeUnitRef, Arc<OwnershipHandoffFreezeState>, RandomState>,
        > = Arc::new(DashMap::with_hasher(RandomState::with_seeds(0, 0, 0, 0)));
        frozen_entities
            .entry(key.clone())
            .or_default()
            .insert(coordination());
        let gate = Arc::new(RelayDispatchGate::new());

        let watch = Arc::new(OwnershipHandoffFreezeWatch::over(
            frozen_entities.entry(key.clone()).or_default().clone(),
        ));
        let waiters = (0..FREEZE_WAITERS)
            .map(|_| nervix_primitives::task::spawn(wait_until_thawed(watch.clone())))
            .collect::<Vec<_>>();

        let releasing_entities = frozen_entities.clone();
        let releasing_domain = domain.clone();
        let released_gate = gate.clone();
        let release = nervix_primitives::task::spawn(async move {
            Runtime::release_entity_alter_hold(
                &releasing_entities,
                &HandoffReleases::default(),
                &releasing_domain,
                EntityAlterHold {
                    held_for: coordination(),
                    gates: engage(
                        std::slice::from_ref(&released_gate),
                        "shuttle ownership handoff",
                        deadline,
                    ),
                    targets: EntityGateTargets::Entities(vec![entity]),
                    purpose: EntityGatePurpose::OwnershipHandoff,
                    quiesced_ingestors: Vec::new(),
                },
            )
            .await;
        });

        release.await.assured(CHECK_TASK_JOINS);
        for waiter in waiters {
            nervix_primitives::task::consume_budget().await;
            waiter.await.assured(CHECK_TASK_JOINS);
        }

        assert!(
            frozen_entities
                .iter()
                .all(|entry| !entry.value().is_frozen()),
            "releasing the only hold lifts the freeze it raised"
        );
        assert!(
            !gate.is_closed(),
            "releasing the hold reopens the relay it fenced"
        );
    });
}

#[test]
fn shuttle_releasing_an_ownership_handoff_wakes_every_waiter_frozen_by_it() {
    let deadline = far_future_deadline(Instant::now());
    explore(move || releasing_an_ownership_handoff_wakes_every_frozen_waiter(deadline));
}

/// The branch task must observe a release that lands while it is deciding whether to wait.
/// Registration must precede the freeze read, or that release has no waiter to wake.
fn observing_an_ownership_handoff_freeze_never_misses_its_release() {
    shuttle::future::block_on(async {
        let domain = DomainName::parse("default").assured("the check names a valid domain");
        let relay = RelayName::parse("events").assured("the check names a valid relay");
        let entity = NodeRef {
            kind: ModelKind::Relay,
            identifier: ModelName::from(&relay),
        };
        let key = DomainNodeUnitRef::single(DomainNodeRef::node_in(
            domain.clone(),
            entity.kind,
            entity.identifier.clone(),
        ));
        let frozen_entities: Arc<
            DashMap<DomainNodeUnitRef, Arc<OwnershipHandoffFreezeState>, RandomState>,
        > = Arc::new(DashMap::with_hasher(RandomState::with_seeds(0, 0, 0, 0)));
        frozen_entities
            .entry(key.clone())
            .or_default()
            .insert(coordination());
        let watch = Arc::new(OwnershipHandoffFreezeWatch::over(
            frozen_entities.entry(key.clone()).or_default().clone(),
        ));

        let waiter = nervix_primitives::task::spawn(wait_until_thawed(watch));
        let releasing_entities = frozen_entities.clone();
        let release = nervix_primitives::task::spawn(async move {
            Runtime::release_entity_alter_hold(
                &releasing_entities,
                &HandoffReleases::default(),
                &domain,
                EntityAlterHold {
                    held_for: coordination(),
                    gates: EntityGateHold {
                        gates: Vec::new(),
                        branch_gates: Vec::new(),
                    },
                    targets: EntityGateTargets::Entities(vec![entity]),
                    purpose: EntityGatePurpose::OwnershipHandoff,
                    quiesced_ingestors: Vec::new(),
                },
            )
            .await;
        });

        release.await.assured(CHECK_TASK_JOINS);
        waiter.await.assured(CHECK_TASK_JOINS);
        assert!(
            frozen_entities
                .iter()
                .all(|entry| !entry.value().is_frozen()),
            "the thawed entity and its waiter both observe the release"
        );
    });
}

#[test]
fn shuttle_an_ownership_handoff_freeze_observation_registers_before_its_read() {
    explore(observing_an_ownership_handoff_freeze_never_misses_its_release);
}

/// The capture freeze follows the participant's real force-flush completion, even when the
/// drain-status owner observes work between the route's output and obligation updates.
fn handoff_freeze_follows_admitted_route_flush(deadline: Instant) {
    shuttle::future::block_on(async {
        let runtime = Runtime::default();
        let domain = DomainName::parse("default").assured("valid domain");
        let entity = NodeRef::new(
            ModelKind::Ingestor,
            ModelName::parse("source").assured("valid source"),
        );
        let targets =
            EntityGateTargets::Units(vec![NodeUnitRef::new(entity.clone(), Unit::SINGLE)]);
        let counters = runtime.node_quiesce_counters(&domain, entity.clone());
        let mut participant = runtime.force_flush_participant(&domain, counters.clone());
        counters.admit(1);
        let observation = StdArc::new(AtomicBool::new(false));
        let freeze = Arc::new(OwnershipHandoffFreezeWatch::new(
            &runtime,
            entity.in_domain(&domain),
        ));
        assert!(
            !runtime
                .freeze_drained_ownership_handoff(
                    &coordination(),
                    &domain,
                    &[],
                    &targets,
                    EntityGatePurpose::OwnershipHandoff,
                )
                .is_drained()
        );
        assert!(!freeze.observe().is_frozen());
        let request = held_drain(
            &runtime,
            &domain,
            targets,
            EntityGatePurpose::OwnershipHandoff,
            deadline,
        );
        let held = runtime
            .entity_drain(&request)
            .assured("the observation names the held gate");

        let flushing_freeze = freeze.clone();
        let published_output = observation.clone();
        let flush = nervix_primitives::task::spawn(async move {
            let completion = participant
                .changed()
                .await
                .assured("the node driving the drain requests the participant's flush");
            assert!(!flushing_freeze.observe().is_frozen());
            // This records publication without contributing a modeled ordering or wakeup.
            published_output.store(true, Ordering::SeqCst);
            counters.withdraw_admitted(1);
            nervix_primitives::task::yield_now().await;
            assert!(
                !flushing_freeze.observe().is_frozen(),
                "the live flush obligation prevents capture"
            );
            assert!(completion.complete());
        });
        let freezing_runtime = runtime.clone();
        let freeze_task = nervix_primitives::task::spawn(async move {
            let status = freezing_runtime
                .drain_held_entity_gate(held, |_, _, _| Ok(()), |_| {})
                .await
                .assured("the participant's completion answers the drain");
            assert!(status.is_drained());
            assert!(
                observation.load(Ordering::SeqCst),
                "capture follows publication of admitted output"
            );
        });
        flush.await.assured(CHECK_TASK_JOINS);
        freeze_task.await.assured(CHECK_TASK_JOINS);
        assert!(freeze.observe().is_frozen());
    });
}

#[test]
fn shuttle_an_ownership_handoff_freezes_only_after_admitted_route_flush_completes() {
    let deadline = far_future_deadline(Instant::now());
    explore(move || handoff_freeze_follows_admitted_route_flush(deadline));
}

/// Two moved junctions, `first` feeding `second` through the relay `between`, which their move's hold
/// leaves open.
struct MovedPair {
    runtime: Runtime,
    domain: DomainName,
    sending: Arc<NodeQuiesceCounters>,
    taking: Arc<NodeQuiesceCounters>,
    sender_freeze: OwnershipHandoffFreezeWatch,
    reader_freeze: OwnershipHandoffFreezeWatch,
    between: OpenRelay,
    registered: NodeQuiesceInputs,
    input: RelayRuntimeFanIn,
    targets: EntityGateTargets,
}

impl MovedPair {
    fn new() -> Self {
        let runtime = Runtime::default();
        let domain = DomainName::parse("default").assured("valid domain");
        let [first, second] = ["first", "second"].map(|name| {
            NodeRef::new(
                ModelKind::Junction,
                ModelName::parse(name).assured("valid junction"),
            )
        });
        let relay = RelayName::parse("between").assured("valid relay");
        let mut nodes = test_event_relays(&["incoming", "between", "result"]);
        nodes.push(test_junction("first", "incoming", "between"));
        nodes.push(test_junction("second", "between", "result"));
        install_test_domain_execution(&runtime, &domain, nodes, DomainRoutingSnapshot::default());
        let between = RelayBoundaryFanout::unparametrized_with_capacity(nonzero!(1_usize));
        runtime.inner.relay_boundary_fanouts.insert(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone()),
            between.clone(),
        );
        let input = between.register_reader(&test_reader("input"), AckMode::Attached);
        let taking = runtime.node_quiesce_counters(&domain, second.clone());
        Self {
            sending: runtime.node_quiesce_counters(&domain, first.clone()),
            registered: NodeQuiesceInputs::register(
                taking.clone(),
                vec![(relay.clone(), input.backlog())],
            ),
            taking,
            sender_freeze: OwnershipHandoffFreezeWatch::new(
                &runtime,
                first.clone().in_domain(&domain),
            ),
            reader_freeze: OwnershipHandoffFreezeWatch::new(
                &runtime,
                second.clone().in_domain(&domain),
            ),
            targets: EntityGateTargets::Units(
                [first, second]
                    .map(|node| NodeUnitRef::new(node, Unit::SINGLE))
                    .to_vec(),
            ),
            between: OpenRelay {
                runtime: runtime.clone(),
                domain: domain.clone(),
                name: relay,
                services: test_services_of(between),
            },
            runtime,
            domain,
            input,
        }
    }
}

/// The relay that the hold of a move leaves open, as its owner hands batches on through it.
struct OpenRelay {
    runtime: Runtime,
    domain: DomainName,
    name: RelayName,
    services: Arc<RelayBoundaryServices>,
}

impl OpenRelay {
    /// What counts a batch from the moment the relay has it until its readers do.
    fn transit(&self) -> Arc<RelayTransit> {
        self.services.fanout.transit().clone()
    }

    /// Hands the batch it admitted on to the junction that reads it.
    async fn hand_on(&self, admitted: RelayTransitStay) {
        let reached = RoutedTestBatch {
            runtime: &self.runtime,
            domain: &self.domain,
            relay: &self.name,
            services: &self.services,
            batch: &quiesce_test_batch(),
            readers: &[RoutedReader {
                node: test_reader("input"),
                mode: AckMode::Attached,
            }],
        }
        .enter()
        .await;
        assert_eq!(reached, Ok(Reached::All));
        drop(admitted);
    }
}

/// A batch passes from one moved junction through the relay the move leaves open to the next moved
/// junction. The relay, the second junction's queue and its work each count it before the one before
/// lets it go, so whichever of them holds it while the hold reads, the hold sees it: the second
/// junction has taken the batch in before its freeze, which would keep it waiting there for good.
fn a_batch_passing_between_moved_junctions_is_taken_in_before_the_freeze(deadline: Instant) {
    shuttle::future::block_on(async {
        let MovedPair {
            runtime,
            domain,
            sending,
            taking,
            sender_freeze: _,
            reader_freeze,
            between,
            registered,
            mut input,
            targets,
        } = MovedPair::new();
        sending.admit(1);
        let request = held_drain(
            &runtime,
            &domain,
            targets,
            EntityGatePurpose::OwnershipHandoff,
            deadline,
        );
        let held = runtime
            .entity_drain(&request)
            .assured("the question names the held gate");

        let (to_relay, in_relay) = oneshot::channel();
        let transit = between.transit();
        let sender = nervix_primitives::task::spawn(async move {
            to_relay
                .send(RelayTransitStay::begin(transit))
                .assured("the relay's owner waits for it");
            sending.withdraw_admitted(1);
        });
        let owner = nervix_primitives::task::spawn(async move {
            let admitted = in_relay.await.assured("the first junction sends one batch");
            between.hand_on(admitted).await;
        });
        let taken = StdArc::new(AtomicBool::new(false));
        let took = taken.clone();
        let reader = nervix_primitives::task::spawn(async move {
            let received =
                std::future::poll_fn(|cx| input.poll_recv_with_quiesce(cx, Some(&taking))).await;
            let (_batch, work) = received.assured("the relay hands one batch on");
            assert!(
                !reader_freeze.observe().is_frozen(),
                "a junction frozen before its batch arrived never takes it in"
            );
            // This records the intake without contributing a modeled ordering or wakeup.
            took.store(true, Ordering::SeqCst);
            drop(work);
            (registered, input)
        });
        let status = runtime
            .drain_held_entity_gate(held, |_, _, _| Ok(()), |_| {})
            .await
            .assured("the hold drains once the batch was taken in");
        assert!(status.is_drained());
        assert!(
            taken.load(Ordering::SeqCst),
            "the hold drained while a batch was still on its way to a moved junction"
        );
        sender.await.assured(CHECK_TASK_JOINS);
        owner.await.assured(CHECK_TASK_JOINS);
        drop(reader.await.assured(CHECK_TASK_JOINS));
    });
}

#[test]
fn shuttle_a_batch_passing_between_moved_junctions_is_taken_in_before_the_freeze() {
    let deadline = far_future_deadline(Instant::now());
    explore(move || {
        a_batch_passing_between_moved_junctions_is_taken_in_before_the_freeze(deadline);
    });
}

/// A timer of the first moved junction falls due while the hold settles, and what it releases goes
/// on to the second one. Either the first junction sees its freeze and leaves the timer to its next
/// owner, or the hold sees the timer's work and settles only once the second junction has taken the
/// batch in. A frozen junction takes nothing in, so a hold that kept it frozen would wait for good.
fn a_timer_racing_the_freeze_leaves_no_batch_at_a_frozen_junction(deadline: Instant) {
    shuttle::future::block_on(async {
        let MovedPair {
            runtime,
            domain,
            sending,
            taking,
            sender_freeze,
            reader_freeze,
            between,
            registered,
            mut input,
            targets,
        } = MovedPair::new();
        let request = held_drain(
            &runtime,
            &domain,
            targets,
            EntityGatePurpose::OwnershipHandoff,
            deadline,
        );
        let held = runtime
            .entity_drain(&request)
            .assured("the question names the held gate");

        let (to_relay, in_relay) = oneshot::channel();
        let transit = between.transit();
        let timer = nervix_primitives::task::spawn(async move {
            let Some(work) = sender_freeze.begin_own_work(&sending) else {
                return;
            };
            to_relay
                .send(RelayTransitStay::begin(transit))
                .assured("the relay's owner waits for it");
            drop(work);
        });
        let released = StdArc::new(AtomicBool::new(false));
        let releasing = released.clone();
        let owner = nervix_primitives::task::spawn(async move {
            if let Ok(admitted) = in_relay.await {
                releasing.store(true, Ordering::SeqCst);
                between.hand_on(admitted).await;
            }
        });
        let taken = StdArc::new(AtomicBool::new(false));
        let took = taken.clone();
        let reader = nervix_primitives::task::spawn(async move {
            let _registered = registered;
            loop {
                let freeze = reader_freeze.observe();
                if freeze.is_frozen() {
                    freeze.changed().await;
                    continue;
                }
                let received =
                    std::future::poll_fn(|cx| input.poll_recv_with_quiesce(cx, Some(&taking)));
                let Some((_batch, work)) = received.await else {
                    return;
                };
                took.store(true, Ordering::SeqCst);
                drop(work);
            }
        });
        let status = runtime
            .drain_held_entity_gate(held, |_, _, _| Ok(()), |_| {})
            .await
            .assured("the hold settles whichever comes first");
        assert!(status.is_drained());
        timer.await.assured(CHECK_TASK_JOINS);
        owner.await.assured(CHECK_TASK_JOINS);
        assert_eq!(
            taken.load(Ordering::SeqCst),
            released.load(Ordering::SeqCst),
            "the second junction froze before it took in what the timer released"
        );
        reader.abort();
        match reader.await {
            Ok(_) | Err(nervix_primitives::task::Cancelled) => {}
        }
    });
}

/// Batches an ingestor hands its route while its node drains the hold of its move or change.
const HANDED_ON_BATCHES: usize = 2;
/// A planned move, whose drain waits for no parked work, and an alteration, whose drain waits for
/// it too. Each drain reads the node's work from another count.
const FLUSHING_PURPOSES: [EntityGatePurpose; 2] = [
    EntityGatePurpose::OwnershipHandoff,
    EntityGatePurpose::ModelAlteration,
];

/// A held gate flushes every batch its ingestor hands to a route, wherever the handing on falls
/// against the route's flush and the drain's registration, reads and waits, so no batch rests in the
/// route and the drain ends. The batch moves from what the ingestor counts to what the route counts,
/// which changes no count the drain reads.
fn a_drain_flushes_every_batch_handed_to_a_route(purpose: EntityGatePurpose, deadline: Instant) {
    shuttle::future::block_on(async {
        let runtime = Runtime::default();
        let domain = DomainName::parse("default").assured("valid domain");
        let entity = NodeRef::new(
            ModelKind::Ingestor,
            ModelName::parse("source").assured("valid source"),
        );
        let targets =
            EntityGateTargets::Units(vec![NodeUnitRef::new(entity.clone(), Unit::SINGLE)]);
        let counters = runtime.node_quiesce_counters(&domain, entity);
        let mut flushes = runtime.force_flush_participant(&domain, counters.clone());
        let mut dispatching = Vec::with_capacity(HANDED_ON_BATCHES);
        for _ in 0..HANDED_ON_BATCHES {
            dispatching.push(NodeQuiesceWorkGuard::begin(counters.clone()));
        }
        let request = held_drain(&runtime, &domain, targets, purpose, deadline);
        let held = runtime
            .entity_drain(&request)
            .assured("the observation names the held gate");

        let ingestor = nervix_primitives::task::spawn(async move {
            let mut route = OutputBufferQuiesceGauge::new(counters);
            let mut buffered = 0_usize;
            while buffered != 0 || !dispatching.is_empty() {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::select! {
                    flush = flushes.changed() => {
                        let flush = flush.assured("the coordinator stays open while the check runs");
                        route.remove_batches(buffered);
                        buffered = 0;
                        flush.complete();
                    }
                    () = nervix_primitives::task::yield_now(), if !dispatching.is_empty() => {
                        route.add_batch();
                        buffered += 1;
                        drop(dispatching.pop());
                    }
                }
            }
            (flushes, route)
        });
        let draining = runtime.clone();
        let drain = nervix_primitives::task::spawn(async move {
            draining
                .drain_held_entity_gate(held, |_, _, _| Ok(()), |_| {})
                .await
        });
        // A batch no flush is asked for would rest in the route, and this join would never return.
        let (mut flushes, route) = ingestor.await.assured(CHECK_TASK_JOINS);
        let finishing = nervix_primitives::task::spawn(async move {
            while let Ok(flush) = flushes.changed().await {
                nervix_primitives::task::consume_budget().await;
                flush.complete();
            }
        });
        let drained = drain
            .await
            .assured(CHECK_TASK_JOINS)
            .assured("nothing ends the hold while the check runs");
        assert!(drained.is_drained());
        finishing.abort();
        drop(route);
    });
}

#[test]
fn shuttle_a_held_gate_flushes_every_batch_handed_to_a_route_around_its_flush() {
    let deadline = far_future_deadline(Instant::now());
    for purpose in FLUSHING_PURPOSES {
        explore(move || a_drain_flushes_every_batch_handed_to_a_route(purpose, deadline));
    }
}

/// Records a relay hands a moved graph node while the node's cluster node drains the hold.
const TAKEN_IN_RECORDS: usize = 2;

/// A held gate flushes every record its graph node takes in from a relay, wherever the taking in
/// falls against the node's flush and the drain's registration, reads and waits, so every
/// acknowledgement the moved ingestor waits for arrives and the drain ends. As in a WASM processor,
/// one task takes the batches in and hands them to the one that keeps them and takes part in the
/// flushes, and no count shows a record once it is kept.
fn a_drain_flushes_every_record_a_graph_node_takes_in(
    purpose: EntityGatePurpose,
    deadline: Instant,
) {
    shuttle::future::block_on(async {
        let runtime = Runtime::default();
        let domain = DomainName::parse("default").assured("valid domain");
        let source = NodeRef::new(
            ModelKind::Ingestor,
            ModelName::parse("source").assured("valid source"),
        );
        let guest = NodeRef::new(
            ModelKind::WasmProcessor,
            ModelName::parse("guest").assured("valid guest"),
        );
        let targets = EntityGateTargets::Units(vec![
            NodeUnitRef::new(source.clone(), Unit::SINGLE),
            NodeUnitRef::new(guest.clone(), Unit::SINGLE),
        ]);
        let roots = Arc::new(AckRootTracker::default());
        runtime.inner.in_flight_by_ingestor.insert(
            DomainNodeUnitRef::new(source.in_domain(&domain), Unit::SINGLE),
            roots.clone(),
        );
        let counters = runtime.node_quiesce_counters(&domain, guest);
        let mut flushes = runtime.force_flush_participant(&domain, counters.clone());
        let relay = ReadersOnlyRelay::with_capacity(NonZeroUsize::MIN);
        let mut input = relay.new_reader();
        let mut records = Vec::with_capacity(TAKEN_IN_RECORDS);
        let mut completions = Vec::with_capacity(TAKEN_IN_RECORDS);
        for value in 0..TAKEN_IN_RECORDS {
            let (acks, completion) = AckSet::tracked_root(roots.clone());
            let value: i64 = value.try_into().assured("the check hands over two records");
            records.push(valued_batch(None, value, acks));
            completions.push(completion);
        }
        let request = held_drain(&runtime, &domain, targets, purpose, deadline);
        let held = runtime
            .entity_drain(&request)
            .assured("the observation names the held gate");

        let handing_over = nervix_primitives::task::spawn(async move {
            for record in records {
                nervix_primitives::task::consume_budget().await;
                relay.publish(record).await;
            }
            relay
        });
        let (taken, mut keeping) = mpsc::channel(1);
        let taking_in = nervix_primitives::task::spawn(async move {
            for _ in 0..TAKEN_IN_RECORDS {
                nervix_primitives::task::consume_budget().await;
                let batch =
                    std::future::poll_fn(|cx| input.poll_recv_with_quiesce(cx, Some(&counters)));
                let batch = batch
                    .await
                    .assured("the relay stays open while the check runs");
                taken
                    .send(batch)
                    .await
                    .assured("the guest takes batches until it delivered every record");
            }
            input
        });
        let guest = nervix_primitives::task::spawn(async move {
            let mut kept = Vec::with_capacity(TAKEN_IN_RECORDS);
            let mut delivered = 0_usize;
            while delivered < TAKEN_IN_RECORDS {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::select! {
                    Some((batch, in_hand)) = keeping.recv() => {
                        kept.push(batch.merged_acks());
                        drop(in_hand);
                    }
                    flush = flushes.changed() => {
                        let flush = flush.assured("the coordinator stays open while the check runs");
                        delivered += kept.len();
                        for acks in kept.drain(..) {
                            acks.ack_success();
                        }
                        flush.complete();
                    }
                }
            }
            flushes
        });
        let draining = runtime.clone();
        let drain = nervix_primitives::task::spawn(async move {
            draining
                .drain_held_entity_gate(held, |_, _, _| Ok(()), |_| {})
                .await
        });
        // A record no flush is asked for would rest in the guest, and this join would never return.
        let mut flushes = guest.await.assured(CHECK_TASK_JOINS);
        let finishing = nervix_primitives::task::spawn(async move {
            while let Ok(flush) = flushes.changed().await {
                nervix_primitives::task::consume_budget().await;
                flush.complete();
            }
        });
        let drained = drain
            .await
            .assured(CHECK_TASK_JOINS)
            .assured("nothing ends the hold while the check runs");
        assert!(drained.is_drained());
        finishing.abort();
        drop(handing_over.await.assured(CHECK_TASK_JOINS));
        drop(taking_in.await.assured(CHECK_TASK_JOINS));
        drop(completions);
    });
}

#[test]
fn shuttle_a_timer_racing_the_freeze_leaves_no_batch_at_a_frozen_junction() {
    let deadline = far_future_deadline(Instant::now());
    explore(move || {
        a_timer_racing_the_freeze_leaves_no_batch_at_a_frozen_junction(deadline);
    });
}

#[test]
fn shuttle_a_held_gate_flushes_every_record_its_graph_node_takes_in_around_its_flush() {
    let deadline = far_future_deadline(Instant::now());
    for purpose in FLUSHING_PURPOSES {
        explore(move || a_drain_flushes_every_record_a_graph_node_takes_in(purpose, deadline));
    }
}

/// The question a coordinator asks about the hold of `targets` that `runtime` keeps for `purpose`.
pub(in crate::runtime) fn held_drain(
    runtime: &Runtime,
    domain: &DomainName,
    targets: EntityGateTargets,
    purpose: EntityGatePurpose,
    deadline: Instant,
) -> EntityDrainRequest {
    let coordination = coordination();
    let operation = Arc::new(EntityGateOperation::new(
        EntityGateScope::new(domain, &[], &targets, purpose),
        deadline,
    ));
    operation.complete(EntityAlterHold {
        held_for: coordination.clone(),
        gates: EntityGateHold {
            gates: Vec::new(),
            branch_gates: Vec::new(),
        },
        targets,
        purpose,
        quiesced_ingestors: Vec::new(),
    });
    runtime
        .inner
        .entity_gate_holds
        .insert(coordination.clone(), operation);
    EntityDrainRequest {
        coordination: question_identity(),
        operation: coordination,
        domain: domain.clone(),
        step: EntityDrainStep::Settle,
    }
}

#[test]
fn shuttle_a_released_entity_drain_leaves_no_capture_freeze() {
    let deadline = far_future_deadline(Instant::now());
    explore(move || {
        shuttle::future::block_on(async move {
            let runtime = Runtime::default();
            let domain = DomainName::parse("default").assured("valid domain");
            let entity = NodeRef::new(
                ModelKind::Ingestor,
                ModelName::parse("source").assured("valid source"),
            );
            let targets =
                EntityGateTargets::Units(vec![NodeUnitRef::new(entity.clone(), Unit::SINGLE)]);
            let freeze = OwnershipHandoffFreezeWatch::new(&runtime, entity.in_domain(&domain));
            let request = held_drain(
                &runtime,
                &domain,
                targets,
                EntityGatePurpose::OwnershipHandoff,
                deadline,
            );
            let held = runtime
                .entity_drain(&request)
                .assured("the observation names the held gate");
            let draining_runtime = runtime.clone();
            let drain = nervix_primitives::task::spawn(async move {
                draining_runtime
                    .drain_held_entity_gate(held, |_, _, _| Ok(()), |_| {})
                    .await
            });
            runtime
                .release_entity_gate_operation(&request.operation, &domain)
                .await
                .assured("the operation releases the held gate");
            if let Ok(status) = drain.await.assured(CHECK_TASK_JOINS) {
                assert!(
                    status.is_drained(),
                    "a completed observation took up the hold"
                );
            }
            assert!(
                !freeze.observe().is_frozen(),
                "release clears the freeze whichever task observed first"
            );
        })
    });
}

fn taking_up_a_hold_as_its_deadline_ends_it_either_keeps_it_or_is_refused(anchor: Instant) {
    shuttle::future::block_on(async {
        let domain = DomainName::parse("default").assured("the check names a valid domain");
        let relay = RelayName::parse("events").assured("the check names a valid relay");
        // Every comparison finds this deadline reached, so only taking the hold up keeps it.
        let operation = Arc::new(EntityGateOperation::new(scope(&domain, &relay), anchor));
        let expiry = nervix_primitives::task::spawn({
            let operation = operation.clone();
            async move { operation.run_lease_to_its_end().await }
        });
        let take_up = nervix_primitives::task::spawn({
            let operation = operation.clone();
            async move { operation.take_up() }
        });

        let taken_up = take_up.await.assured(CHECK_TASK_JOINS);
        if taken_up {
            assert!(
                operation.lease_runs_at(anchor),
                "a hold its coordinator took up outlasts its deadline"
            );
            // Its coordinator releases it, which ends the task that waits for its end as well.
            operation.end_lease();
        }
        expiry.await.assured(CHECK_TASK_JOINS);
        assert!(
            !operation.lease_runs_at(anchor),
            "a hold that reached its end keeps nothing any more"
        );
        assert!(
            !operation.take_up(),
            "a hold that ended is never taken up again"
        );
    });
}

/// Taking up a hold as its deadline ends it either keeps the hold past the deadline or finds it
/// ended and is refused, never both: the coordinator of a planned move never believes in a hold
/// that has already let traffic through. The release of a kept hold always ends the task that waits
/// for the hold's end.
#[test]
fn shuttle_taking_up_a_hold_as_its_deadline_ends_it_either_keeps_it_or_is_refused() {
    let anchor = Instant::now();
    explore(move || taking_up_a_hold_as_its_deadline_ends_it_either_keeps_it_or_is_refused(anchor));
}

fn an_asked_end_is_asked_once_and_leaves_the_hold_to_its_release(anchor: Instant) {
    shuttle::future::block_on(async {
        let domain = DomainName::parse("default").assured("the check names a valid domain");
        let relay = RelayName::parse("events").assured("the check names a valid relay");
        let operation = Arc::new(EntityGateOperation::new(
            scope(&domain, &relay),
            far_future_deadline(anchor),
        ));
        let lease = nervix_primitives::task::spawn({
            let operation = operation.clone();
            async move { operation.run_lease_to_its_end().await }
        });
        let take_up = nervix_primitives::task::spawn({
            let operation = operation.clone();
            async move { operation.take_up() }
        });
        let ends = [operation.clone(), operation.clone()]
            .map(|operation| nervix_primitives::task::spawn(async move { operation.begin_end() }));

        let mut asked = 0_usize;
        for end in ends {
            if end.await.assured(CHECK_TASK_JOINS) {
                asked = asked
                    .checked_add(1)
                    .assured("two tasks ask for the end at most twice");
            }
        }
        assert_eq!(asked, 1, "exactly one task waits for the end it asked for");
        take_up.await.assured(CHECK_TASK_JOINS);
        assert!(
            operation.lease_runs_at(anchor),
            "a hold whose end was asked for lasts until it is released"
        );
        assert!(
            !operation.take_up(),
            "a hold whose end was asked for is never taken up again"
        );

        operation.end_lease();
        lease.await.assured(CHECK_TASK_JOINS);
        assert!(!operation.lease_runs_at(anchor));
        assert!(
            !operation.begin_end(),
            "a hold that ended has no end to ask for"
        );
    });
}

/// The end of a hold is asked for once, however many releases and reconciliations ask for it and
/// whether or not its coordinator took it up meanwhile, and the hold lasts until it is released,
/// which always ends the task that waits for its end.
#[test]
fn shuttle_an_asked_end_is_asked_once_and_leaves_the_hold_to_its_release() {
    let anchor = Instant::now();
    explore(move || an_asked_end_is_asked_once_and_leaves_the_hold_to_its_release(anchor));
}

/// The step of the recorded move whose hold the move-end check engages.
fn move_step() -> GateOperation {
    GateOperation::Move(MoveStep {
        id: MoveId::from_u128(42),
        leader: ClusterNodeName::parse("leader-a").assured("the check names a valid cluster node"),
        term: 3,
        recorded_at: 9,
    })
}

/// Ends a recorded move's hold the way a node does once it applied the move's end, or the way the
/// move's executor releases it: both release the exact operation the map holds.
async fn end_the_move_hold(
    holds: Arc<DashMap<GateOperation, Arc<EntityGateOperation>, RandomState>>,
    frozen: Arc<DashMap<DomainNodeUnitRef, Arc<OwnershipHandoffFreezeState>, RandomState>>,
    operation: Arc<EntityGateOperation>,
    asks_for_the_end: bool,
) {
    if asks_for_the_end {
        // Whichever end asks first, the release below takes the hold exactly once: an end the
        // other release already finished is not asked for again, so the answer decides nothing.
        operation.begin_end();
    }
    Runtime::release_entity_gate_operation_from_state(
        &holds,
        &frozen,
        &HandoffReleases::default(),
        &move_step(),
        &operation,
    )
    .await;
}

/// What the drain reading of a recorded move's hold reports while its move's end races it.
#[derive(Debug, Default)]
struct MoveHoldRecords {
    /// Readings that took the hold up, after which a capture reads the frozen state.
    taken_up: AtomicUsize,
    /// Readings that found the hold ended or ending, and froze nothing a release does not lift.
    refused: AtomicUsize,
}

/// Reads a recorded move's hold drained the way a participant's drain status does: while the
/// operation stays registered, it publishes the capture freeze and takes the hold up.
async fn read_drained_and_take_up(
    holds: Arc<DashMap<GateOperation, Arc<EntityGateOperation>, RandomState>>,
    frozen: Arc<DashMap<DomainNodeUnitRef, Arc<OwnershipHandoffFreezeState>, RandomState>>,
    key: DomainNodeUnitRef,
    records: StdArc<MoveHoldRecords>,
) {
    let held_for = move_step();
    let operation = match holds.get(&held_for) {
        Some(operation) => operation.value().clone(),
        None => {
            records.refused.fetch_add(1, Ordering::SeqCst);
            return;
        }
    };
    if operation.wait_until_held().await.is_err() {
        records.refused.fetch_add(1, Ordering::SeqCst);
        return;
    }
    // Registered: the release cannot take the operation out of the map before the freeze is
    // published, as the drain status keeps its map entry while it publishes.
    let Some(registered) = holds.get(&held_for) else {
        records.refused.fetch_add(1, Ordering::SeqCst);
        return;
    };
    frozen
        .entry(key.clone())
        .or_default()
        .insert(held_for.clone());
    let taken_up = registered.take_up();
    drop(registered);
    if taken_up {
        records.taken_up.fetch_add(1, Ordering::SeqCst);
    } else {
        records.refused.fetch_add(1, Ordering::SeqCst);
    }
}

/// A node applies a recorded move's end while the move's hold is still being engaged, a capture's
/// drain reading takes it up, and the move's executor releases it too. Whatever the order, the hold
/// ends exactly once, the relay its gate fenced opens again, the capture either took the hold up
/// while it held or froze nothing, and no freeze outlives the hold.
fn a_moves_end_racing_its_engagement_and_capture_has_one_outcome(deadline: Instant) {
    shuttle::future::block_on(async {
        let domain = DomainName::parse("default").assured("the check names a valid domain");
        let relay = RelayName::parse("events").assured("the check names a valid relay");
        let entity = NodeRef {
            kind: ModelKind::Relay,
            identifier: ModelName::from(&relay),
        };
        let key = DomainNodeUnitRef::single(DomainNodeRef::node_in(
            domain.clone(),
            entity.kind,
            entity.identifier.clone(),
        ));
        let scope = EntityGateScope::new(
            &domain,
            std::slice::from_ref(&relay),
            &EntityGateTargets::Entities(vec![entity.clone()]),
            EntityGatePurpose::OwnershipHandoff,
        );
        let holds: Arc<DashMap<GateOperation, Arc<EntityGateOperation>, RandomState>> =
            Arc::new(DashMap::with_hasher(RandomState::with_seeds(0, 0, 0, 0)));
        let frozen: Arc<DashMap<DomainNodeUnitRef, Arc<OwnershipHandoffFreezeState>, RandomState>> =
            Arc::new(DashMap::with_hasher(RandomState::with_seeds(0, 0, 0, 0)));
        let operation = Arc::new(EntityGateOperation::new(scope, deadline));
        holds.insert(move_step(), operation.clone());
        let gate = Arc::new(RelayDispatchGate::new());
        let records = StdArc::new(MoveHoldRecords::default());

        let engaging = operation.clone();
        let engaged_gate = gate.clone();
        let engaged_entity = entity.clone();
        let engagement = nervix_primitives::task::spawn(async move {
            nervix_primitives::task::yield_now().await;
            engaging.complete(EntityAlterHold {
                held_for: move_step(),
                gates: engage(
                    std::slice::from_ref(&engaged_gate),
                    "shuttle recorded move",
                    deadline,
                ),
                targets: EntityGateTargets::Entities(vec![engaged_entity]),
                purpose: EntityGatePurpose::OwnershipHandoff,
                quiesced_ingestors: Vec::new(),
            });
        });
        let capture = nervix_primitives::task::spawn(read_drained_and_take_up(
            holds.clone(),
            frozen.clone(),
            key.clone(),
            records.clone(),
        ));
        let applied_end = nervix_primitives::task::spawn(end_the_move_hold(
            holds.clone(),
            frozen.clone(),
            operation.clone(),
            true,
        ));
        let executor_release = nervix_primitives::task::spawn(end_the_move_hold(
            holds.clone(),
            frozen.clone(),
            operation.clone(),
            false,
        ));

        engagement.await.assured(CHECK_TASK_JOINS);
        capture.await.assured(CHECK_TASK_JOINS);
        applied_end.await.assured(CHECK_TASK_JOINS);
        executor_release.await.assured(CHECK_TASK_JOINS);

        assert_eq!(
            records
                .taken_up
                .load(Ordering::SeqCst)
                .checked_add(records.refused.load(Ordering::SeqCst))
                .assured("both counts total the one capture this check spawned"),
            1,
            "the capture's drain reading has exactly one outcome"
        );
        assert!(
            holds.get(&move_step()).is_none(),
            "the move's end takes its hold out of the node's holds exactly once"
        );
        assert!(
            !operation.is_held(),
            "an ended move's hold is no longer reported held"
        );
        assert!(
            !gate.is_closed(),
            "the end of the move reopens the relay its hold fenced"
        );
        assert!(
            frozen.iter().all(|entry| !entry.value().is_frozen()),
            "no capture freeze outlives the hold of the move that raised it"
        );
    });
}

#[test]
fn shuttle_a_moves_end_racing_its_engagement_and_capture_has_one_outcome() {
    let deadline = far_future_deadline(Instant::now());
    explore(move || a_moves_end_racing_its_engagement_and_capture_has_one_outcome(deadline));
}
