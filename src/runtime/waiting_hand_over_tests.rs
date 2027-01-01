//! A parametrized route takes nothing further from its source while the batch in its hand waits.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of a route in whose hand a batch waits: for its place in the relay, at a closed
//!   gate, or behind the batch of its branch that is on its way to an owner on another node. They
//!   cover what the route takes meanwhile, in which order its batches reach the relay, and how an
//!   enforced stop ends the wait.
//! - **Depends on.** The production routes and their supervisor, the relay boundary and its gates,
//!   the node's branch tables and a loopback interconnect.
//! - **Must not know.** How a source reads or confirms what it hands a route.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::ClusterNodeName;
use nervix_primitives::time::sleep;

use super::{
    route_teardown::{
        ENTRY, TenantRecord, TenantRelay, TenantRoute, WAIT, feed, outcome, running_domain,
        tenant_key, tenant_orders,
    },
    *,
};
use crate::{
    runtime::{
        RuntimeEvent,
        parametrizer_partition::TestBranchPartition,
        test_fixtures::{assert_no_runtime_events, schedule_parametrizer},
    },
    runtime_ack::AckCompletion,
};

/// Longer than anything a test's tasks still do. The paused clock advances only once every task is
/// idle.
const UNTIL_IDLE: Duration = Duration::from_secs(60);

/// Names the branches `acme` and `globex` in this node's table, so the supervisor of a route asks
/// nobody about them.
fn name_tenants(runtime: &Runtime, domain: &DomainName) -> TestBranchPartition {
    schedule_parametrizer(runtime, domain);
    runtime.install_test_branch_partition(
        domain,
        &named("by_tenant"),
        Unit::SINGLE,
        named("node-1"),
        [(tenant_key("acme"), 1), (tenant_key("globex"), 2)],
    )
}

/// The supervisor of a route into a relay with one place for each branch. Nobody reads the relay
/// until the test does.
struct TenantEntry {
    supervisor: Arc<BranchExecutionRuntime>,
    relay: TenantRelay,
    _tenants: TestBranchPartition,
}

/// A source on its way to hand a route its records, and what it learns of each of them.
struct Fed<const RECORDS: usize> {
    feeder: JoinHandle<()>,
    completions: [AckCompletion; RECORDS],
}

impl TenantEntry {
    fn start() -> Self {
        let (runtime, domain) = running_domain();
        let tenants = name_tenants(&runtime, &domain);
        let relay = TenantRelay::over(
            test_services_of(tenant_orders(&runtime, &domain, 1)),
            ModelKind::Ingestor,
        );
        let supervisor = BranchExecutionRuntime::new(
            runtime,
            domain,
            named(ENTRY),
            relay.template.clone(),
            Duration::from_secs(30),
        );
        Self {
            supervisor,
            relay,
            _tenants: tenants,
        }
    }

    /// Hands the route the batches of `records`, a tenant's value each, in this order.
    fn feed<const RECORDS: usize>(&self, records: [(&str, u32); RECORDS]) -> Fed<RECORDS> {
        let mut hand_overs = Vec::with_capacity(RECORDS);
        let completions = records.map(|(tenant, value)| {
            let TenantRecord { batch, completion } = TenantRecord::new(tenant, value);
            hand_overs.push(Box::new(BranchHandOver::counted_apart(batch)));
            completion
        });
        Fed {
            feeder: feed(self.supervisor.sender(), hand_overs),
            completions,
        }
    }
}

/// A batch of `acme` waits for the place that the one before it has. The route takes nothing further
/// meanwhile, so the batches of `globex` wait with their source, although that branch has room. Once
/// the relay's reader goes on, every batch arrives once, in the order its source gave it.
#[nervix_primitives::test(start_paused = true)]
async fn a_batch_that_waits_for_its_place_holds_back_the_batches_of_other_branches() {
    let mut entry = TenantEntry::start();
    let Fed {
        feeder,
        completions,
    } = entry.feed([("acme", 1), ("acme", 2), ("globex", 3), ("globex", 4)]);

    sleep(UNTIL_IDLE).await;
    assert!(
        !feeder.is_finished(),
        "the source keeps the last batch while the second one waits"
    );
    assert_eq!(
        entry.relay.delivered.pending_len(),
        1,
        "the relay has the first batch, and none that passed the second"
    );

    assert_eq!(
        entry.relay.receive(4).await,
        [1, 2, 3, 4].map(RuntimeValue::U32)
    );
    for completion in completions {
        assert_eq!(outcome(completion).await, AckOutcome::Ack);
    }
    feeder.await.expect("the source handed over every batch");
    entry.supervisor.stop(RouteStop::Finish).await;
}

/// A hold closes the relay before a batch enters it. The batch waits at the gate with its place in
/// hand, and the route takes nothing further. Once the hold ends, every batch arrives once, in the
/// order its source gave it.
#[nervix_primitives::test(start_paused = true)]
async fn a_batch_that_waits_at_a_closed_gate_holds_back_the_batches_of_other_branches() {
    let mut entry = TenantEntry::start();
    let mut hold = entry.relay.services.fanout.engage_hold(
        None,
        RelayHold::Entries,
        Instant::now() + WAIT,
        "the test holds the relay",
    );
    for gate in &mut hold {
        assert!(
            gate.wait_quiescent().await,
            "nobody is on the way into the relay"
        );
    }
    let Fed {
        feeder,
        completions,
    } = entry.feed([("acme", 1), ("globex", 2), ("globex", 3)]);

    sleep(UNTIL_IDLE).await;
    assert!(
        !feeder.is_finished(),
        "the source keeps the last batch while the first one waits"
    );
    assert_eq!(
        entry.relay.delivered.pending_len(),
        0,
        "nothing enters a closed relay"
    );

    drop(hold);
    assert_eq!(
        entry.relay.receive(3).await,
        [1, 2, 3].map(RuntimeValue::U32)
    );
    for completion in completions {
        assert_eq!(outcome(completion).await, AckOutcome::Ack);
    }
    feeder.await.expect("the source handed over every batch");
    entry.supervisor.stop(RouteStop::Finish).await;
}

/// A batch on its way to the relay's owner on another node no longer waits here. So the route goes on
/// with the batches of other branches, which travel beside it. The next batch of the same branch
/// follows it on the branch's own way to that owner, so it waits here until the first one arrived.
#[nervix_primitives::test(start_paused = true)]
async fn batches_of_several_branches_travel_to_another_node_at_the_same_time() {
    let (runtime, domain) = running_domain();
    attach_loopback_cluster(&runtime, &named("node-1")).await;
    let _tenants = name_tenants(&runtime, &domain);
    let dispatcher = runtime
        .inner
        .remote_dispatcher
        .load_full()
        .expect("attaching the loopback cluster attaches the dispatcher");
    let services = Arc::new(RelayBoundaryServices::new(
        tenant_orders(&runtime, &domain, 1),
        &RemoteRuntimeConsumers::default(),
        Some(dispatcher),
        RelayPartitioning::Whole,
        Arc::new(AckRootTracker::default()),
    ));
    // Nothing routes to this node, so whatever is on its way to it stays on its way.
    services.replace_owner_routes(
        &RelayOwnerRoutes::single(named::<ClusterNodeName>("node-2")),
        RouteChange::Planned,
    );
    let relay = TenantRelay::over(services, ModelKind::Ingestor);
    let entry = named(ENTRY);
    let domain_clock = runtime
        .bind_domain_clock(&domain)
        .expect("the fixture installs a running unpaced clock");
    let (ending, told) = watch::channel(RouteEnding::Running);
    let context = BranchExecutionDispatchContext {
        runtime_handle: &runtime,
        domain: &domain,
        ingestor: &entry,
        template: &relay.template,
        domain_clock: &domain_clock,
        ending: &told,
    };
    let mut branches = EntrypointBranches::new();
    let mut lanes = BranchDispatchLanes::default();
    let [first, beside, behind] = [("acme", 1), ("globex", 2), ("acme", 3)]
        .map(|(tenant, value)| TenantRecord::new(tenant, value));

    for batch in [first.batch, beside.batch] {
        let admitted = lanes.admit(BranchHandOver::counted_apart(batch));
        BranchExecutionRuntime::dispatch_hand_over(context, &mut branches, admitted, &mut lanes)
            .await;
        timeout(WAIT, WaitingHandOver::departed(lanes.waiting.as_ref()))
            .await
            .expect("nothing of its branch is ahead of the batch");
        lanes.waiting = None;
    }
    assert_eq!(
        lanes.pending.len(),
        2,
        "the batches of both branches are on their way"
    );
    let admitted = lanes.admit(BranchHandOver::counted_apart(behind.batch));
    BranchExecutionRuntime::dispatch_hand_over(context, &mut branches, admitted, &mut lanes).await;
    assert!(
        matches!(lanes.waiting, Some(WaitingHandOver::BehindItsBranch { .. })),
        "the second batch of a branch follows the first"
    );

    let stop = RouteStop::Now;
    ending.send_replace(RouteEnding::Ending(stop));
    let (_route, mut input) = mpsc::channel(1);
    timeout(
        WAIT,
        BranchExecutionRuntime::end_route(
            context,
            stop,
            &mut input,
            &mut branches,
            &mut lanes,
            &mut None,
        ),
    )
    .await
    .expect("an enforced stop waits for no answer of the relay's owner");
    assert_eq!(
        outcome(behind.completion).await,
        AckOutcome::NoAck(ENFORCED_ROUTE_STOP.to_string())
    );
    for cut in [first.completion, beside.completion] {
        let outcome = outcome(cut).await;
        assert!(
            matches!(outcome, AckOutcome::NoAck(_)),
            "a batch that an enforced stop cuts goes back to its source, found {outcome:?}"
        );
    }
}

/// What feeds a route ends before an enforced stop ends the route itself. So the route holds nothing
/// back from the stop's announcement on: it refuses the batches that would wait behind the one in its
/// hand, and the task that feeds it ends.
#[nervix_primitives::test(start_paused = true)]
async fn an_announced_enforced_stop_lets_the_feeder_of_a_waiting_route_end() {
    let mut entry = TenantEntry::start();
    let Fed {
        feeder,
        completions,
    } = entry.feed([
        ("acme", 1),
        ("acme", 2),
        ("acme", 3),
        ("acme", 4),
        ("acme", 5),
    ]);
    sleep(UNTIL_IDLE).await;
    assert!(
        !feeder.is_finished(),
        "the source keeps the last batches while the second one waits"
    );

    entry.supervisor.begin_stop(RouteStop::Now);
    timeout(WAIT, feeder)
        .await
        .expect("the route takes what its feeder still brings")
        .expect("the source handed over every batch");
    timeout(WAIT, entry.supervisor.stop(RouteStop::Now))
        .await
        .expect("an enforced stop waits for no place in the relay");

    let [in_the_relay, in_hand, behind @ ..] = completions;
    assert_eq!(entry.relay.receive(1).await, [RuntimeValue::U32(1)]);
    assert_eq!(outcome(in_the_relay).await, AckOutcome::Ack);
    let in_hand = outcome(in_hand).await;
    assert!(
        matches!(in_hand, AckOutcome::NoAck(_)),
        "a delivery that an enforced stop cuts goes back to its source, found {in_hand:?}"
    );
    for refused in behind {
        assert_eq!(
            outcome(refused).await,
            AckOutcome::NoAck(ENFORCED_ROUTE_STOP.to_string())
        );
    }
}

/// While a batch waits for its place, the route holds one more on its way to the supervisor and has
/// another in its own hand. An enforced stop refuses both for that reason. It reports only the
/// delivery it cut.
#[nervix_primitives::test(start_paused = true)]
async fn an_enforced_stop_refuses_what_a_waiting_route_has_on_the_way_to_its_branches() {
    let (runtime, domain) = running_domain();
    let _tenants = name_tenants(&runtime, &domain);
    let relay = TenantRelay::over(
        test_services_of(tenant_orders(&runtime, &domain, 1)),
        ModelKind::Ingestor,
    );
    let mut tenants = TenantRoute::into_relay(&runtime, &domain, relay);
    // The domain began to stop, so the route goes by this node's table and asks no owner about the
    // branch. Until the stop is enforced it holds back like any other route.
    tenants.route.begin_stop(RouteStop::FinishWithDomain);
    let mut events = runtime.subscribe_events();
    let mut completions = Vec::new();
    for value in 1..=5 {
        completions.push(tenants.hand_over(TenantRecord::new("acme", value)).await);
        // The route hands this record on, as a batch of its own, before the next one comes.
        sleep(UNTIL_IDLE).await;
    }

    timeout(WAIT, tenants.route.stop(RouteStop::Now))
        .await
        .expect("an enforced stop waits for no place in the relay");

    let mut completions = completions.into_iter();
    let mut next = || completions.next().expect("the route took five records");
    let (in_the_relay, in_hand) = (next(), next());
    assert_eq!(tenants.relay.receive(1).await, [RuntimeValue::U32(1)]);
    assert_eq!(outcome(in_the_relay).await, AckOutcome::Ack);
    let in_hand = outcome(in_hand).await;
    assert!(
        matches!(in_hand, AckOutcome::NoAck(_)),
        "a delivery that an enforced stop cuts goes back to its source, found {in_hand:?}"
    );
    for refused in completions {
        assert_eq!(
            outcome(refused).await,
            AckOutcome::NoAck(ENFORCED_ROUTE_STOP.to_string())
        );
    }
    let RuntimeEvent::Error(cut) = events.recv().await.expect("the runtime keeps its events");
    assert!(
        cut.message.contains("relay producer lifetime ended"),
        "the stop reports the delivery it cut, found {cut:?}"
    );
    assert_no_runtime_events(&mut events).await;
}

#[cfg(feature = "shuttle")]
mod shuttle_checks {
    use nervix_model_harness::shuttle::{check_pct, check_random, check_spinning_interleavings};

    use super::*;
    use crate::runtime::test_fixtures::let_the_raced_work_go_on;

    const MODEL_TASK_JOINS: &str =
        "Shuttle fails the execution when a model task panics, so no join observes one";
    const PCT_DEPTH: usize = 3;
    const PCT_ITERATIONS: usize = 1_000;
    const RANDOM_ITERATIONS: usize = 1_000;

    /// The relay's reader takes batches while the route dispatches, so a batch can get its place
    /// before, while or after the next one comes to wait. In every order the relay gets the batches
    /// as their source gave them, across branches too: a batch that passed a waiting one would arrive
    /// ahead of it. The route's planned stop finds every wait ended.
    #[test]
    fn shuttle_no_batch_passes_one_that_waits_in_its_routes_hand() {
        check_spinning_interleavings(|| {
            shuttle::future::block_on(async {
                let mut entry = TenantEntry::start();
                let Fed {
                    feeder,
                    completions,
                } = entry.feed([("acme", 1), ("acme", 2), ("globex", 3)]);
                let stopping = nervix_primitives::task::spawn({
                    let supervisor = entry.supervisor.clone();
                    async move {
                        feeder.await.assured(MODEL_TASK_JOINS);
                        supervisor.stop(RouteStop::Finish).await;
                    }
                });

                assert_eq!(
                    entry.relay.receive(3).await,
                    [1, 2, 3].map(RuntimeValue::U32),
                    "every batch reaches the relay once, in its source's order"
                );
                for completion in completions {
                    assert_eq!(completion.wait().await, AckOutcome::Ack);
                }
                stopping.await.assured(MODEL_TASK_JOINS);
            });
        });
    }

    /// Nobody reads the relay, so a route that held something back after the stop's announcement would
    /// hold up its feeder for good, which Shuttle reports as a deadlock. Wherever the announcement
    /// finds the route, the feeder ends, then the route, and the source of every batch learns what
    /// became of it.
    #[test]
    fn shuttle_an_enforced_stop_ends_a_routes_wait_wherever_it_finds_it() {
        // The raced stop starts after a random number of turns, which a depth-first search refuses,
        // so random and PCT schedules explore the race.
        let race = || shuttle::future::block_on(an_enforced_stop_racing_a_waiting_route());
        check_random(race, RANDOM_ITERATIONS);
        check_pct(race, PCT_ITERATIONS, PCT_DEPTH);
    }

    async fn an_enforced_stop_racing_a_waiting_route() {
        let mut entry = TenantEntry::start();
        let Fed {
            feeder,
            completions,
        } = entry.feed([("acme", 1), ("acme", 2), ("globex", 3), ("acme", 4)]);
        let_the_raced_work_go_on().await;
        entry.supervisor.begin_stop(RouteStop::Now);
        feeder.await.assured(MODEL_TASK_JOINS);
        entry.supervisor.stop(RouteStop::Now).await;

        let mut delivered = 0_usize;
        while let RelayTryRecv::Batch(batch) = entry.relay.delivered.try_recv() {
            batch.ack_success();
            delivered += 1;
        }
        let mut acknowledged = 0_usize;
        for completion in completions {
            if completion.wait().await == AckOutcome::Ack {
                acknowledged += 1;
            }
        }
        assert_eq!(
            acknowledged, delivered,
            "a source is told of a delivery exactly for the batches the relay took"
        );
    }
}
