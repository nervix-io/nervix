//! A window's result that falls due while a swap waits to end the window.
//!
//! Layer: test harness.
//! - **Owns.** The test that such a result leaves once: at its time from a window that the swap
//!   replaces where it runs, and from the node that went on from the window's state where a forced
//!   recovery took the window away, unless the swap fails here.
//! - **Depends on.** The production swap, the domain's clock, which the test holds, the swap fault
//!   injection and the runtime's test fixtures.
//! - **Must not know.** What a window computes, or how a copy of its state gets to another node.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use futures_util::future::join;
use nervix_models::{AckMode, OwnershipStateRecoveryOutcome, OwnershipTransition, ScheduledDomain};
use nervix_primitives::time::{sleep, timeout};

use super::*;
use crate::{
    runtime::test_fixtures::{
        node_worker_stack::on_a_node_worker_stack,
        running_domain::{node_running, relay_services, swap_running_domain},
    },
    runtime_ack::{AckOutcome, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// How long the test waits for what has to happen. Only a hang takes this long.
const PATIENCE: Duration = Duration::from_secs(120);

/// How long the window is, in the domain's time.
const WIDTH: Duration = Duration::from_secs(60 * 60);

/// What a change makes of the window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    /// The change alters it, and another task goes on from its state on the same node.
    Altered,
    /// Node-2 went on from a copy of its state while node-1 was thought to be gone.
    TakenOver,
}

fn cluster_node(name: &str) -> ClusterNodeName {
    named(name)
}

fn window() -> NodeRef {
    NodeRef::new(ModelKind::WindowProcessor, named::<ModelName>("counts"))
}

/// Rows go from `incoming` through the window `counts` to `totals`, and through the junction `last`
/// to `outgoing`, all on node-1.
///
/// With a `fate` this is the schedule a change commits, which replaces the junction as well: it
/// reads `spare` from then on. So the swap holds `totals`, and ends the window before it does. An
/// altered window sends the rows it has no room for to `spare`: only an arm that sends to another
/// relay than before has the window replaced, and any other new arm takes effect while it runs.
fn schedule(domain: &DomainName, mode: AckMode, fate: Option<Fate>) -> ScheduledDomain {
    let mode = match mode {
        AckMode::Attached => "ATTACHED",
        AckMode::Detached => "DETACHED",
    };
    let arms = match fate {
        Some(Fate::Altered) => "ON LIMIT ERROR SEND TO spare SET seq = input.seq",
        Some(Fate::TakenOver) | None => "",
    };
    let spare = if fate.is_some() { ", spare" } else { "" };
    let counts = format!(
        "CREATE WINDOW PROCESSOR counts FROM incoming {mode} WIDTH 1h DURATION STEP 1h DURATION \
         MAX STATE SIZE 1MiB UNPARAMETRIZED {arms} TO totals SET seq = COUNT(input.seq)"
    );
    let last = format!(
        "CREATE JUNCTION last FROM totals{spare} ATTACHED UNPARAMETRIZED TO outgoing INHERIT ALL \
         FLUSH IMMEDIATE"
    );
    // The schema comes before the relays, and no node owns it.
    let mut nodes = test_event_relays(&["incoming", "totals", "spare", "outgoing"]);
    let mut placed = nodes.split_off(1);
    placed.extend(scheduled_statements(&[&counts, &last]));
    let (this_node, next_owner) = (cluster_node("node-1"), cluster_node("node-2"));
    for node in placed {
        if fate != Some(Fate::TakenOver) || node.identity() != window() {
            nodes.push(node.placed_on(Some(this_node.clone()), vec![this_node.clone()]));
            continue;
        }
        let mut node = node.placed_on(Some(next_owner.clone()), vec![next_owner.clone()]);
        for unit in node.placement.units.values_mut() {
            unit.ownership_transition = Some(OwnershipTransition {
                id: "taken-from-a-live-node".into(),
                source: this_node.clone(),
                destination: next_owner.clone(),
                state_recovery: OwnershipStateRecoveryOutcome::Unverified,
                resets: Vec::new(),
            });
        }
        nodes.push(node);
    }
    ScheduledDomain::new(domain.clone(), nodes, Vec::new())
}

/// The window with its neighbours, running on node-1.
struct RunningWindow {
    runtime: Runtime,
    domain: DomainName,
    mode: AckMode,
    /// The work the window counts.
    work: Arc<NodeQuiesceCounters>,
}

impl RunningWindow {
    async fn start(mode: AckMode) -> Self {
        let domain = domain("default");
        let scheduled = schedule(&domain, mode, None);
        let runtime = node_running("node-1", &domain, scheduled).await;
        let work = runtime.node_quiesce_counters(&domain, window());
        Self {
            runtime,
            domain,
            mode,
            work,
        }
    }

    /// Stops the domain's time and has the window take in one row, whose result falls due an hour
    /// later.
    async fn open(&self) {
        let clock = self
            .runtime
            .domain_clock_lifecycle(&self.domain)
            .assured("the node runs the domain");
        let now = clock
            .execution_snapshot()
            .assured("the clock of a running domain can be read")
            .now();
        clock.hold(now);
        let schema = self
            .runtime
            .inner
            .executions
            .get(&self.domain)
            .assured("the test domain keeps its execution installed")
            .relay_schemas
            .get(&named::<RelayName>("incoming"))
            .assured("the fixture declares the relay")
            .clone();
        let (source, answer) = AckSet::root();
        let row = test_runtime_row([("seq".to_string(), RuntimeValue::I64(7))])
            .with_ingested_at_watermarks(now);
        let batch = RelayRecordBatch::single(schema, None, row, source.clone())
            .assured("the row matches the schema of the relay");
        let services = relay_services(&self.runtime, &self.domain, "incoming");
        let taken = self
            .runtime
            .ingest_stream_boundary_message(&self.domain, &named("incoming"), &services, &batch)
            .await;
        assert!(
            taken.is_ok(),
            "the owner of a running relay takes every row"
        );
        source.ack_success();
        drop(batch);
        let answer = timeout(PATIENCE, answer.wait())
            .await
            .expect("the row is answered once the window or its relay has it");
        assert_eq!(answer, AckOutcome::Ack);
        // The relay in front of a `DETACHED` window answers while the window is still taking the
        // row in.
        let taken_in = timeout(PATIENCE, async {
            while self.work.queued() != 0 || self.work.admitted_work() != 0 {
                nervix_primitives::task::consume_budget().await;
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        assert!(taken_in.is_ok(), "the window takes the row in");
    }

    /// Lets the hour of the window pass, and waits until the window has looked at the clock again.
    async fn let_its_time_run_out(&self) {
        let clock = self
            .runtime
            .domain_clock_lifecycle(&self.domain)
            .assured("the node runs the domain");
        let now = clock
            .execution_snapshot()
            .assured("the clock of a running domain can be read")
            .now();
        clock.hold(
            now.checked_add(WIDTH)
                .assured("an hour from now is a timestamp"),
        );
        self.flush().await;
    }

    /// Has the window send whatever it can send now.
    async fn flush(&self) {
        let flushes = self
            .runtime
            .inner
            .force_flush_by_domain
            .get(&self.domain)
            .assured("a running processor takes part in its domain's flushes")
            .value()
            .clone();
        let flushed = timeout(
            PATIENCE,
            flushes.flush_units(std::slice::from_ref(&self.work)),
        )
        .await;
        assert!(flushed.is_ok(), "nothing keeps the window from its flush");
    }

    /// How many results the window has put into `totals`.
    fn results(&self) -> u64 {
        relay_services(&self.runtime, &self.domain, "totals")
            .fanout
            .transit()
            .admissions()
    }

    /// Waits until the window, or whatever went on from its state here, has sent `expected`
    /// results, and makes sure that no other one follows.
    async fn expect_results(&self, expected: u64) {
        let sent = timeout(PATIENCE, async {
            while self.results() < expected {
                nervix_primitives::task::consume_budget().await;
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        assert!(
            sent.is_ok(),
            "a window whose time has run out sends its result"
        );
        self.flush().await;
        assert_eq!(self.results(), expected);
    }

    /// Waits until the window has heard that a swap ends it.
    async fn until_it_leaves(&self) {
        let tenure = self
            .runtime
            .inner
            .executions
            .get(&self.domain)
            .assured("the test domain keeps its execution installed")
            .node_tasks
            .get(&NodeUnitRef::new(window(), Unit::SINGLE))
            .assured("node-1 runs the window until the swap ends it")
            .tenure
            .subscribe();
        let told = timeout(PATIENCE, UnitTenure::until_it_ends(&tenure)).await;
        assert!(told.is_ok(), "the swap comes to the window");
    }

    async fn swap(&self, fate: Fate) -> error_stack::Result<(), RuntimeError> {
        let installed = schedule(&self.domain, self.mode, None);
        let desired = schedule(&self.domain, self.mode, Some(fate));
        let swapped = swap_running_domain(&self.runtime, &self.domain, &installed, &desired);
        timeout(PATIENCE, swapped)
            .await
            .expect("a swap never waits for what it holds back itself")
    }
}

/// The swap waits until the window has handed on what it holds, which can take long. Here the test
/// makes it take until the window's time has run out. A swap that fails afterwards leaves the
/// domain running as before, with the window and its state.
#[rstest::rstest]
fn a_result_that_falls_due_while_a_swap_waits_for_its_window_leaves_once(
    #[values(AckMode::Attached, AckMode::Detached)] mode: AckMode,
    #[values(Fate::Altered, Fate::TakenOver)] fate: Fate,
    #[values(false, true)] fails: bool,
) {
    on_a_node_worker_stack(async move {
        let counts = RunningWindow::start(mode).await;
        counts.open().await;
        let faults = &counts.runtime.inner.fault_injection;
        let local_node = cluster_node("node-1");
        if fails {
            let junction = NodeRef::new(ModelKind::Junction, named::<ModelName>("last"));
            faults.fail_entity_swaps_while_replacing_on(&local_node, &counts.domain, junction);
        }

        let unfinished = NodeQuiesceWorkGuard::begin(counts.work.clone());
        let meanwhile = async {
            counts.until_it_leaves().await;
            counts.let_its_time_run_out().await;
            let sent = counts.results();
            drop(unfinished);
            sent
        };
        let (swapped, sent_meanwhile) = join(counts.swap(fate), meanwhile).await;
        assert_eq!(swapped.is_err(), fails, "{swapped:?}");
        faults.clear_entity_swap_failures_on(&local_node, &counts.domain);
        let expected_meanwhile = match fate {
            Fate::Altered => 1,
            Fate::TakenOver => 0,
        };
        assert_eq!(sent_meanwhile, expected_meanwhile);

        // Node-2 sends the result of the window it took over, unless the window goes on here.
        let expected = match fate {
            Fate::Altered => 1,
            Fate::TakenOver => u64::from(fails),
        };
        counts.expect_results(expected).await;
    });
}

fn reorderer_node() -> NodeRef {
    NodeRef::new(ModelKind::Reorderer, named::<ModelName>("held"))
}

fn correlator_node() -> NodeRef {
    NodeRef::new(ModelKind::Correlator, named::<ModelName>("pairing"))
}

fn planned_move_reorderer_schedule(domain: &DomainName, moved: bool) -> ScheduledDomain {
    let held_stmt = "CREATE REORDERER held FROM incoming BY SCHEMA event INHERIT seq MAX TIME 6s \
                     UNPARAMETRIZED TO result INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB";
    let spare = if moved { ", spare" } else { "" };
    let last_stmt = format!(
        "CREATE JUNCTION last FROM result{spare} ATTACHED UNPARAMETRIZED TO outgoing INHERIT ALL \
         FLUSH IMMEDIATE"
    );
    let mut nodes = test_event_relays(&["incoming", "result", "spare", "outgoing"]);
    let mut placed = nodes.split_off(1);
    placed.extend(scheduled_statements(&[held_stmt, &last_stmt]));
    let (node_1, node_2) = (cluster_node("node-1"), cluster_node("node-2"));
    for node in placed {
        let owner = if moved && node.identity() == reorderer_node() {
            &node_2
        } else {
            &node_1
        };
        nodes.push(node.placed_on(Some(owner.clone()), vec![owner.clone()]));
    }
    ScheduledDomain::new(domain.clone(), nodes, Vec::new())
}

fn planned_move_correlator_schedule(domain: &DomainName, moved: bool) -> ScheduledDomain {
    let pairing_stmt = "CREATE CORRELATOR pairing LEFT FROM orders RIGHT FROM payments CORRELATE \
                        BY SCHEMA event LEFT INHERIT seq RIGHT INHERIT seq MATCH EARLIEST MAX \
                        TIME 6s ON CORRELATION TIMEOUT SEND TO aside, DROP UNPARAMETRIZED TO \
                        paired SET seq = left.seq FLUSH IMMEDIATE";
    let after_stmt = "CREATE JUNCTION after_aside FROM aside ATTACHED UNPARAMETRIZED TO outgoing \
                      INHERIT ALL FLUSH IMMEDIATE";
    let mut nodes = test_event_relays(&["orders", "payments", "aside", "paired", "outgoing"]);
    let mut placed = nodes.split_off(1);
    placed.extend(scheduled_statements(&[pairing_stmt, after_stmt]));
    let (node_1, node_2) = (cluster_node("node-1"), cluster_node("node-2"));
    for node in placed {
        let owner = if moved && node.identity() == correlator_node() {
            &node_2
        } else {
            &node_1
        };
        nodes.push(node.placed_on(Some(owner.clone()), vec![owner.clone()]));
    }
    ScheduledDomain::new(domain.clone(), nodes, Vec::new())
}

async fn feed_single_row(
    runtime: &Runtime,
    domain: &DomainName,
    relay: &str,
    seq: i64,
    now: nervix_models::Timestamp,
) -> crate::runtime_ack::AckCompletion {
    let schema = runtime
        .inner
        .executions
        .get(domain)
        .assured("the test domain keeps its execution installed")
        .relay_schemas
        .get(&named::<RelayName>(relay))
        .assured("the fixture declares the relay")
        .clone();
    let (source, answer) = AckSet::root();
    let row = test_runtime_row([("seq".to_string(), RuntimeValue::I64(seq))])
        .with_ingested_at_watermarks(now);
    let batch = RelayRecordBatch::single(schema, None, row, source.clone())
        .assured("the row matches the schema of the relay");
    let services = relay_services(runtime, domain, relay);
    let taken = runtime
        .ingest_stream_boundary_message(domain, &named(relay), &services, &batch)
        .await;
    assert!(
        taken.is_ok(),
        "the owner of a running relay takes every row"
    );
    source.ack_success();
    drop(batch);
    answer
}

async fn wait_processor_idle(work: &NodeQuiesceCounters) {
    let idle = timeout(PATIENCE, async {
        while work.queued() != 0 || work.admitted_work() != 0 {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    assert!(idle.is_ok(), "the processor takes the row in");
}

/// A planned move holds `result` closed while moving a reorderer together with a downstream
/// reader of `result`. When a held row falls due before the swap stops the reorderer, the
/// reorderer hands the due row off to `DeferredOwnerDeliveries` and the swap completes without
/// deadlocking on the move's own `Producers` gate. On a failed swap rollback, the deferred row
/// waits without touching stale routes until the retry swap publishes and the move's hold ends,
/// then arrives exactly once.
#[rstest::rstest]
fn a_planned_move_of_a_reorderer_and_its_output_relay_delivers_due_rows_once(
    #[values(false, true)] fails: bool,
) {
    on_a_node_worker_stack(async move {
        let domain = domain("default");
        let installed = planned_move_reorderer_schedule(&domain, false);
        let desired = planned_move_reorderer_schedule(&domain, true);
        let runtime = node_running("node-1", &domain, installed.clone()).await;
        let work = runtime.node_quiesce_counters(&domain, reorderer_node());
        let mut observed = relay_services(&runtime, &domain, "result")
            .fanout
            .register_reader(&test_reader("observed"), AckMode::Attached);

        let clock = runtime
            .domain_clock_lifecycle(&domain)
            .assured("the node runs the domain");
        let now = clock
            .execution_snapshot()
            .assured("the clock of a running domain can be read")
            .now();
        clock.hold(now);
        let answer = feed_single_row(&runtime, &domain, "incoming", 42, now).await;
        wait_processor_idle(&work).await;

        let last = NodeRef::new(ModelKind::Junction, named::<ModelName>("last"));
        let coord =
            GateOperation::Coordination(CoordinationIdentity::new(cluster_node("node-1"), 1, 1));
        let targets = EntityGateTargets::Units(vec![
            NodeUnitRef::new(reorderer_node(), Unit::SINGLE),
            NodeUnitRef::new(last.clone(), Unit::SINGLE),
        ]);
        runtime
            .engage_entity_gate_operation(
                &coord,
                &domain,
                &[named("incoming"), named("result")],
                &targets,
                EntityGatePurpose::OwnershipHandoff,
                EntityGateLease {
                    deadline: Instant::now() + Duration::from_secs(60),
                    reason: "planned move reorderer with output relay",
                },
            )
            .await
            .assured("ownership handoff gate engages");

        // Advance the domain clock past MAX TIME (6s) so the held row falls due during the move.
        clock.hold(
            now.checked_add(Duration::from_secs(7))
                .assured("seven seconds after now fits the clock"),
        );

        let local_node = cluster_node("node-1");
        if fails {
            runtime
                .inner
                .fault_injection
                .fail_entity_swaps_while_replacing_on(&local_node, &domain, last.clone());
        }

        let first_try = timeout(
            PATIENCE,
            swap_running_domain(&runtime, &domain, &installed, &desired),
        )
        .await
        .expect("a planned-move swap never deadlocks on its own OwnershipHandoff gate");
        assert_eq!(first_try.is_err(), fails, "{first_try:?}");

        let result_services = relay_services(&runtime, &domain, "result");
        assert!(
            result_services.fanout.outstanding_work_len() >= 1,
            "the deferred due row stays counted in transit until the hold releases"
        );

        if fails {
            runtime
                .inner
                .fault_injection
                .clear_entity_swap_failures_on(&local_node, &domain);
            // Even while rolled back, nothing was delivered prematurely onto stale routes.
            assert!(
                timeout(Duration::from_millis(50), observed.recv())
                    .await
                    .is_err(),
                "a rolled-back planned move must not deliver deferred rows before a retry \
                 publishes"
            );
            timeout(
                PATIENCE,
                swap_running_domain(&runtime, &domain, &installed, &desired),
            )
            .await
            .expect("the retry swap finishes without deadlock")
            .assured("the retry swap succeeds once the fault clears");
        }

        // Before the coordinated OwnershipHandoff hold releases, the drainer waits for every
        // participant to install the revision rather than fanning out prematurely.
        assert!(
            timeout(Duration::from_millis(50), observed.recv())
                .await
                .is_err(),
            "deferred planned-move rows wait until OwnershipHandoff releases"
        );

        runtime
            .release_entity_gate_operation(&coord, &domain)
            .await
            .assured("ownership handoff gate releases");

        let delivered = timeout(PATIENCE, observed.recv())
            .await
            .expect("the deferred due row arrives once the planned hold releases")
            .assured("the test consumer stays attached");
        assert_eq!(delivered.batch.batch().num_rows(), 1);
        assert_eq!(
            delivered.batch.value(0, "seq").ok().flatten(),
            Some(RuntimeValue::I64(42))
        );
        delivered.ack_success();
        assert_eq!(
            timeout(PATIENCE, answer.wait())
                .await
                .expect("the source ack completes once the deferred due row is consumed"),
            AckOutcome::Ack
        );

        // No duplicate arrives and transit settles cleanly to zero.
        assert!(
            timeout(Duration::from_millis(50), observed.recv())
                .await
                .is_err(),
            "the due row arrives once, never twice"
        );
        let settled = timeout(PATIENCE, async {
            while result_services.fanout.outstanding_work_len() != 0 {
                nervix_primitives::task::consume_budget().await;
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        assert!(settled.is_ok(), "transit accounting returns to zero");
    });
}

/// A planned move that closes a correlator's timeout relay (`aside`) completes when an unmatched
/// row times out during the move, and delivers the timed-out row once after the hold releases.
#[test]
fn a_planned_move_of_a_correlator_and_its_timeout_relay_delivers_timed_out_rows_once() {
    on_a_node_worker_stack(async move {
        let domain = domain("default");
        let installed = planned_move_correlator_schedule(&domain, false);
        let desired = planned_move_correlator_schedule(&domain, true);
        let runtime = node_running("node-1", &domain, installed.clone()).await;
        let work = runtime.node_quiesce_counters(&domain, correlator_node());
        let mut observed = relay_services(&runtime, &domain, "aside")
            .fanout
            .register_reader(&test_reader("observed"), AckMode::Attached);

        let clock = runtime
            .domain_clock_lifecycle(&domain)
            .assured("the node runs the domain");
        let now = clock
            .execution_snapshot()
            .assured("the clock of a running domain can be read")
            .now();
        clock.hold(now);
        let answer = feed_single_row(&runtime, &domain, "orders", 99, now).await;
        wait_processor_idle(&work).await;

        let after = NodeRef::new(ModelKind::Junction, named::<ModelName>("after_aside"));
        let coord =
            GateOperation::Coordination(CoordinationIdentity::new(cluster_node("node-1"), 1, 2));
        let targets = EntityGateTargets::Units(vec![
            NodeUnitRef::new(correlator_node(), Unit::SINGLE),
            NodeUnitRef::new(after, Unit::SINGLE),
        ]);
        runtime
            .engage_entity_gate_operation(
                &coord,
                &domain,
                &[named("orders"), named("payments"), named("aside")],
                &targets,
                EntityGatePurpose::OwnershipHandoff,
                EntityGateLease {
                    deadline: Instant::now() + Duration::from_secs(60),
                    reason: "planned move correlator with timeout relay",
                },
            )
            .await
            .assured("ownership handoff gate engages");

        clock.hold(
            now.checked_add(Duration::from_secs(7))
                .assured("seven seconds after now fits the clock"),
        );

        timeout(
            PATIENCE,
            swap_running_domain(&runtime, &domain, &installed, &desired),
        )
        .await
        .expect("a planned-move correlator swap never deadlocks on its own OwnershipHandoff gate")
        .assured("the correlator swap succeeds");

        runtime
            .release_entity_gate_operation(&coord, &domain)
            .await
            .assured("ownership handoff gate releases");

        let delivered = timeout(PATIENCE, observed.recv())
            .await
            .expect("the timed-out row arrives once the planned hold releases")
            .assured("the test consumer stays attached");
        assert_eq!(delivered.batch.batch().num_rows(), 1);
        assert_eq!(
            delivered.batch.value(0, "seq").ok().flatten(),
            Some(RuntimeValue::I64(99))
        );
        delivered.ack_success();
        assert_eq!(
            timeout(PATIENCE, answer.wait())
                .await
                .expect("the source ack completes once the deferred timed-out row is consumed"),
            AckOutcome::Ack
        );
        assert!(
            timeout(Duration::from_millis(50), observed.recv())
                .await
                .is_err(),
            "the timed-out row arrives once, never twice"
        );
    });
}

/// An error arm (or direct producer flush via `ingest_stream_boundary_message`) writing into a
/// relay held by an active planned move hands off into `DeferredOwnerDeliveries` without
/// deadlocking on the `Producers` gate and delivers once the swap publishes and the hold releases.
#[test]
fn a_planned_move_error_arm_writing_into_a_held_relay_finishes_and_delivers_once() {
    on_a_node_worker_stack(async move {
        let domain = domain("default");
        let installed = planned_move_reorderer_schedule(&domain, false);
        let runtime = node_running("node-1", &domain, installed).await;
        let result_services = relay_services(&runtime, &domain, "result");
        let mut observed = result_services
            .fanout
            .register_reader(&test_reader("observed"), AckMode::Attached);

        let last = NodeRef::new(ModelKind::Junction, named::<ModelName>("last"));
        let coord =
            GateOperation::Coordination(CoordinationIdentity::new(cluster_node("node-1"), 1, 3));
        let targets = EntityGateTargets::Units(vec![
            NodeUnitRef::new(reorderer_node(), Unit::SINGLE),
            NodeUnitRef::new(last, Unit::SINGLE),
        ]);
        runtime
            .engage_entity_gate_operation(
                &coord,
                &domain,
                &[named("incoming"), named("result")],
                &targets,
                EntityGatePurpose::OwnershipHandoff,
                EntityGateLease {
                    deadline: Instant::now() + Duration::from_secs(60),
                    reason: "planned move with error-arm relay",
                },
            )
            .await
            .assured("ownership handoff gate engages");

        let reassignments = vec![NodeUnitRef::new(reorderer_node(), Unit::SINGLE)];
        let held = runtime.planned_move_held_relay_units(&domain, &reassignments);
        let (units, releases) = held
            .get(&named::<RelayName>("result"))
            .assured("result is held by the matching planned move");
        let units = units.iter().copied().collect::<Vec<_>>();
        let guard = RelayBoundaryServices::begin_planned_move_handoff(
            &result_services,
            &units,
            releases.clone(),
        );

        // Simulate an error arm flushing into the held relay via `ingest_stream_boundary_message`.
        let schema = runtime
            .inner
            .executions
            .get(&domain)
            .assured("domain execution is installed")
            .relay_schemas
            .get(&named::<RelayName>("result"))
            .assured("result schema exists")
            .clone();
        let (root, completion) = AckSet::root();
        let batch = RelayRecordBatch::single(
            schema,
            None,
            test_runtime_row([("seq".to_string(), RuntimeValue::I64(77))]),
            root.clone(),
        )
        .assured("error row matches result schema");
        timeout(
            PATIENCE,
            runtime.ingest_stream_boundary_message(
                &domain,
                &named("result"),
                &result_services,
                &batch,
            ),
        )
        .await
        .expect("error-arm delivery into a held relay never deadlocks while handoff is armed")
        .assured("error-arm delivery hands off cleanly");
        root.ack_success();
        drop(batch);

        // Publish swap routes, disarm guard, and release the OwnershipHandoff hold.
        result_services.notify_swap_published();
        drop(guard);
        runtime
            .release_entity_gate_operation(&coord, &domain)
            .await
            .assured("ownership handoff gate releases");

        let delivered = timeout(PATIENCE, observed.recv())
            .await
            .expect("error-arm row arrives once the planned hold releases")
            .assured("consumer stays attached");
        assert_eq!(
            delivered.batch.value(0, "seq").ok().flatten(),
            Some(RuntimeValue::I64(77))
        );
        delivered.ack_success();
        assert_eq!(
            timeout(PATIENCE, completion.wait())
                .await
                .expect("source ack completes"),
            AckOutcome::Ack
        );
    });
}

/// An active `OwnershipHandoff` hold for one set of units must never arm planned-move deferred
/// handoff for an unrelated swap touching disjoint units.
#[test]
fn an_unrelated_planned_move_hold_does_not_arm_deferred_handoff_for_another_swap() {
    on_a_node_worker_stack(async move {
        let domain = domain("default");
        let installed = planned_move_reorderer_schedule(&domain, false);
        let runtime = node_running("node-1", &domain, installed).await;

        let coord =
            GateOperation::Coordination(CoordinationIdentity::new(cluster_node("node-1"), 1, 4));
        let targets =
            EntityGateTargets::Units(vec![NodeUnitRef::new(reorderer_node(), Unit::SINGLE)]);
        runtime
            .engage_entity_gate_operation(
                &coord,
                &domain,
                &[named("incoming"), named("result")],
                &targets,
                EntityGatePurpose::OwnershipHandoff,
                EntityGateLease {
                    deadline: Instant::now() + Duration::from_secs(60),
                    reason: "unrelated planned move hold",
                },
            )
            .await
            .assured("ownership handoff gate engages");

        let unrelated = vec![NodeUnitRef::new(
            NodeRef::new(ModelKind::Junction, named::<ModelName>("last")),
            Unit::SINGLE,
        )];
        assert!(
            runtime
                .planned_move_held_relay_units(&domain, &unrelated)
                .is_empty(),
            "an unrelated swap must not match another planned move's hold"
        );
        assert!(
            runtime
                .planned_move_held_relay_units(&domain, &[])
                .is_empty(),
            "a swap with no reassignments must not match a planned move's hold"
        );

        runtime
            .release_entity_gate_operation(&coord, &domain)
            .await
            .assured("ownership handoff gate releases");
    });
}
