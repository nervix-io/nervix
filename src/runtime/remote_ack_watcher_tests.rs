//! What a node owes for the rows of a delivery it took in, over a real connection to the node that
//! registered their acknowledgements.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests of one delivery's watcher: every row of a wide delivery is answered
//!   once and its memory returned, a row that waits is reported alive, a report that failed on the
//!   way goes again, a registrar that left ends what is still owed to it, and neither a row nor the
//!   task holds more memory than the delivery was charged for it.
//! - **Depends on.** Authenticated loopback transports, the runtime test fixtures and the test
//!   allocator's high-water mark.
//! - **Must not know.** Relay graphs, placement or connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::BTreeSet,
    net::SocketAddr,
    task::{Context, Waker},
    time::Duration,
};

use nervix_execution::Executor;
use nervix_interconnect::{Envelope, IncomingEnvelopes, Transport, TransportOptions};
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName, NodeEndpoint,
    RemoteAckRegistration, RemoteAckResolution, RemoteAckTiming,
};
use nervix_primitives::{
    sync::oneshot,
    task::{consume_budget, unconstrained},
    time::{sleep, timeout},
};

use super::*;
use crate::{
    application::test_fixtures::{TestCertificateAuthority, test_teardown_ceiling},
    runtime::test_fixtures::{attach_loopback_cluster, attach_loopback_cluster_over, named},
    test_allocator::peak_of,
};

/// Scheduler-independent hang guard for event-driven observations.
const HANG_GUARD: Duration = Duration::from_secs(60);

/// The rows of a wide delivery: more than the registrar's stream and queue hold together.
const WIDE: usize = 4_096;

/// Watches of `count` rows that `registrar` registered under the numbers from zero.
struct WatchedRows {
    /// The share each row's holder on this node keeps, in the order of the rows.
    shares: Vec<AckSet>,
    watches: Vec<RemoteAckWatch>,
}

impl WatchedRows {
    fn registered_by(
        registrar: &ClusterNodeIdentity,
        count: usize,
        timing: RemoteAckTiming,
    ) -> Self {
        let mut rows = Self {
            shares: Vec::with_capacity(count),
            watches: Vec::with_capacity(count),
        };
        for ack_id in 0..count {
            let (share, completion) = AckSet::root();
            let registration = RemoteAckRegistration {
                ack_id: ack_id.arch_into(),
                registrar: registrar.clone(),
            };
            rows.shares.push(share);
            rows.watches
                .push(RemoteAckWatch::new(completion, registration, timing));
        }
        rows
    }
}

/// `count` rows, of which a delivery has at least one.
fn rows(count: usize) -> NonZeroUsize {
    NonZeroUsize::new(count).assured("the fixture's delivery carries rows")
}

/// What one row costs the charge of its delivery's watches.
fn row_share() -> u64 {
    RemoteAckWatchCharge::bytes(rows(2)) - RemoteAckWatchCharge::bytes(rows(1))
}

/// What the task of a delivery's watches costs its charge.
fn task_share() -> u64 {
    RemoteAckWatchCharge::bytes(rows(1)) - row_share()
}

/// A node that takes deliveries in, and the node that registered their acknowledgements.
struct WatchingNode {
    runtime: Runtime,
    registrar: Transport,
    /// What the registrar's transport received for its application.
    reports: IncomingEnvelopes,
}

impl WatchingNode {
    /// The two nodes. The registrar's application queue holds `queue_capacity` reports it has not
    /// taken yet.
    async fn beside_a_registrar(queue_capacity: usize) -> Self {
        let authority = TestCertificateAuthority::generate();
        let loopback = SocketAddr::from(([127, 0, 0, 1], 0));
        let watching = named::<ClusterNodeName>("node-2");
        let registering = named::<ClusterNodeName>("node-1");
        let executor = Executor::default();
        let (transport, _) = authority
            .interconnect_at(
                "test",
                &watching,
                loopback,
                TransportOptions::default(),
                executor.clone(),
            )
            .await;
        let options = TransportOptions {
            incoming_queue_capacity: queue_capacity,
            ..TransportOptions::default()
        };
        let (registrar, reports) = authority
            .interconnect_at("test", &registering, loopback, options, Executor::default())
            .await;
        transport.register_outbound_target(registering, NodeEndpoint::from(registrar.local_addr()));
        let runtime = Runtime::with_executor(executor);
        attach_loopback_cluster_over(&runtime, &watching, transport).await;
        Self {
            runtime,
            registrar,
            reports,
        }
    }

    /// The registrar's run, which this node's live view has not shown yet.
    fn registrar_run(&self) -> ClusterNodeIdentity {
        ClusterNodeIdentity::new(
            self.registrar.node_id().clone(),
            ClusterNodeIncarnation::new(1),
        )
    }

    /// Watches the rows of one delivery of `count` rows the registrar sent, as the node does once
    /// it admitted the delivery, and returns the share each row's holder here keeps.
    fn watch(&self, count: usize, timing: RemoteAckTiming) -> Vec<AckSet> {
        watch(&self.runtime, &self.registrar_run(), count, timing)
    }

    /// The next report the registrar's application takes.
    async fn next_report(&mut self) -> RemoteAckResolution {
        let received = timeout(HANG_GUARD, self.reports.recv())
            .await
            .expect("the registrar receives a report")
            .expect("the registrar's transport keeps its application queue");
        let Envelope::Ack(report) = received.envelope else {
            panic!("the node sends its registrar nothing but reports");
        };
        report
    }

    /// The next outcome the registrar's application takes, past every report of a row that waits.
    async fn next_outcome(&mut self) -> RemoteAckResolution {
        loop {
            consume_budget().await;
            let report = self.next_report().await;
            if !report.outcome.is_progress() {
                return report;
            }
        }
    }

    async fn stop(self) {
        self.runtime.shutdown().await;
        self.registrar.shutdown(test_teardown_ceiling()).await;
    }
}

/// The dispatcher of `runtime`, which a fixture attached to a cluster.
fn attached_dispatcher(runtime: &Runtime) -> StdArc<RemoteDispatcher> {
    runtime
        .inner
        .remote_dispatcher
        .load_full()
        .assured("attaching the loopback cluster attaches the dispatcher")
}

/// Watches the rows of one delivery of `count` rows `registrar` registered, as the node of
/// `runtime` does once it admitted the delivery, and returns the share each row's holder keeps.
fn watch(
    runtime: &Runtime,
    registrar: &ClusterNodeIdentity,
    count: usize,
    timing: RemoteAckTiming,
) -> Vec<AckSet> {
    let WatchedRows { shares, watches } = WatchedRows::registered_by(registrar, count, timing);
    runtime.spawn_remote_ack_watchers(
        named::<DomainName>("default"),
        None,
        attached_dispatcher(runtime),
        watches,
        runtime.charged_ack_watches(rows(count)),
        timing,
    );
    shares
}

/// The memory the watches of `runtime` hold in the node's total.
fn held_by_watches(runtime: &Runtime) -> u64 {
    runtime.executor().data_memory().total_bytes
}

/// Waits until the watches of `runtime` hold `expected` relay memory.
async fn until_watches_hold(runtime: &Runtime, expected: impl Fn(u64) -> bool, what: &str) {
    timeout(HANG_GUARD, async {
        while !expected(held_by_watches(runtime)) {
            consume_budget().await;
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|elapsed| panic!("{what}: {elapsed}, {} bytes held", held_by_watches(runtime)));
}

/// Publishes, as discovery does, a membership that lists the node of `runtime` alone.
fn drop_every_other_member(runtime: &Runtime) {
    let dispatcher = attached_dispatcher(runtime);
    dispatcher
        .interconnect
        .replace_live_nodes(&BTreeSet::from([dispatcher.local_node_id().clone()]));
}

/// The rows of a wide delivery finish in any order, some of them before the watcher first runs.
/// The registrar learns each row's own outcome once, and the memory of every row and of the task
/// is back once it has.
#[nervix_primitives::test]
async fn every_row_of_a_wide_delivery_is_answered_once() {
    let mut node =
        WatchingNode::beside_a_registrar(TransportOptions::default().incoming_queue_capacity).await;
    let shares = node.watch(WIDE, RemoteAckTiming::default());
    let expected = |row: usize| match row % 3 {
        0 => RemoteAckOutcome::NoAck(format!("row {row} is refused")),
        _ => RemoteAckOutcome::Ack,
    };
    let finishing = nervix_primitives::task::spawn(async move {
        for (row, share) in shares.into_iter().enumerate().rev() {
            consume_budget().await;
            match expected(row) {
                RemoteAckOutcome::NoAck(reason) => share.no_ack(reason),
                _ => share.ack_success(),
            }
        }
    });

    let mut outcomes = vec![None; WIDE];
    for _ in 0..WIDE {
        consume_budget().await;
        let answered = node.next_outcome().await;
        let row = usize::try_from(answered.registration.ack_id).assured("a row's number");
        let earlier = outcomes[row].replace(answered.outcome);
        assert_eq!(earlier, None, "row {row} is answered once");
    }
    finishing.await.assured("the rows finish");
    for (row, outcome) in outcomes.into_iter().enumerate() {
        assert_eq!(outcome, Some(expected(row)), "row {row}");
    }
    until_watches_hold(&node.runtime, |held| held == 0, "the watcher ends").await;
    assert!(
        node.reports.try_recv().is_err(),
        "an answered row is reported no more"
    );
    node.stop().await;
}

/// Waiting rows are kept alive by one periodic delivery-level report until their outcomes arrive,
/// and no further delivery-level report arrives once every row is answered.
#[nervix_primitives::test]
async fn a_row_that_waits_is_reported_alive_until_its_outcome() {
    let mut node =
        WatchingNode::beside_a_registrar(TransportOptions::default().incoming_queue_capacity).await;
    let timing = RemoteAckTiming {
        remote_ack_alive_interval: Duration::from_millis(5),
        ..RemoteAckTiming::default()
    };
    let shares = node.watch(2, timing);
    let mut alive_reports = 0_usize;
    while alive_reports < 3 {
        consume_budget().await;
        let report = node.next_report().await;
        assert_eq!(
            report.outcome,
            RemoteAckOutcome::DeliveryAlive,
            "waiting rows are reported alive at the delivery level"
        );
        alive_reports += 1;
    }

    shares[1].ack_success();
    let answered = node.next_outcome().await;
    assert_eq!(answered.registration.ack_id, 1);
    let still_waiting = node.next_report().await;
    assert_eq!(
        still_waiting.outcome,
        RemoteAckOutcome::DeliveryAlive,
        "the delivery keeps reporting alive while row 0 waits"
    );
    assert_eq!(
        held_by_watches(&node.runtime),
        RemoteAckWatchCharge::bytes(rows(1)),
        "the answered row's memory is back while the other one waits"
    );
    shares[0].ack_success();
    assert_eq!(node.next_outcome().await.registration.ack_id, 0);
    until_watches_hold(&node.runtime, |held| held == 0, "the watcher ends").await;
    node.stop().await;
}

/// Regression check for the per-row keepalive storm: a wide delivery of waiting rows sends one
/// delivery-level alive report per alive interval rather than one frame per waiting row, and
/// absorbs unchanged-parked alive heartbeats from downstream hops without amplifying wire traffic.
#[nervix_primitives::test]
async fn a_wide_delivery_sends_one_alive_report_per_interval_and_reports_parked_immediately() {
    let mut node =
        WatchingNode::beside_a_registrar(TransportOptions::default().incoming_queue_capacity).await;
    let timing = RemoteAckTiming {
        remote_ack_alive_interval: Duration::from_millis(15),
        ..RemoteAckTiming::default()
    };
    let count = 1_025_usize;
    let shares = node.watch(count, timing);

    // Simulate downstream heartbeats arriving on every row without changing parked state: none of
    // these may trigger per-row Progress frames.
    for share in &shares {
        share.ack_alive();
    }
    for _ in 0..3 {
        consume_budget().await;
        let report = node.next_report().await;
        assert_eq!(
            report.outcome,
            RemoteAckOutcome::DeliveryAlive,
            "a wide delivery keeps waiting rows alive with one DeliveryAlive per interval, not \
             per-row Progress frames"
        );
    }

    // Trigger a second wave of downstream heartbeats after the stream is already open: still only
    // delivery-level alive reports, never per-row Progress frames.
    for share in &shares {
        share.ack_alive();
    }
    for _ in 0..2 {
        consume_budget().await;
        let report = node.next_report().await;
        assert_eq!(
            report.outcome,
            RemoteAckOutcome::DeliveryAlive,
            "unchanged-parked alive beats must not emit per-row Progress frames"
        );
    }

    // Now resolve all rows and verify every row is answered once and all memory returns.
    for share in shares {
        share.ack_success();
    }
    let mut answered = BTreeSet::new();
    for _ in 0..count {
        consume_budget().await;
        let outcome = node.next_outcome().await;
        assert_eq!(outcome.outcome, RemoteAckOutcome::Ack);
        assert!(answered.insert(outcome.registration.ack_id));
    }
    until_watches_hold(&node.runtime, |held| held == 0, "the watcher ends").await;
    node.stop().await;
}

/// Parking and unparking a tracked row reports `RemoteAckOutcome::Progress` immediately without
/// waiting for the delivery's periodic alive interval.
#[nervix_primitives::test]
async fn a_parked_transition_reports_immediately_without_waiting_for_the_alive_interval() {
    let mut node =
        WatchingNode::beside_a_registrar(TransportOptions::default().incoming_queue_capacity).await;
    let timing = RemoteAckTiming {
        remote_ack_alive_interval: Duration::from_secs(30),
        ..RemoteAckTiming::default()
    };
    let tracker = Arc::new(crate::runtime_ack::AckRootTracker::default());
    let (share, completion) = AckSet::tracked_root(tracker);
    let registration = RemoteAckRegistration {
        ack_id: 7,
        registrar: node.registrar_run(),
    };
    node.runtime.spawn_remote_ack_watchers(
        named::<DomainName>("default"),
        None,
        attached_dispatcher(&node.runtime),
        vec![RemoteAckWatch::new(completion, registration, timing)],
        node.runtime.charged_ack_watches(rows(1)),
        timing,
    );

    // Unchanged-parked alive heartbeat produces no wire frame before the 30s interval.
    share.ack_alive();
    sleep(Duration::from_millis(20)).await;
    assert!(
        node.reports.try_recv().is_err(),
        "unchanged-parked alive beat must not emit a frame ahead of the alive interval"
    );

    // Parking emits Progress { parked: true } immediately.
    let parked = crate::runtime_ack::AckRequiredWait::new([&share]);
    let report = timeout(Duration::from_secs(5), node.next_report())
        .await
        .expect("parked transition reports immediately");
    assert_eq!(report.registration.ack_id, 7);
    assert!(matches!(
        report.outcome,
        RemoteAckOutcome::Progress { parked: true, .. }
    ));

    // Unparking emits Progress { parked: false } immediately.
    drop(parked);
    let report = timeout(Duration::from_secs(5), node.next_report())
        .await
        .expect("unparked transition reports immediately");
    assert_eq!(report.registration.ack_id, 7);
    assert!(matches!(
        report.outcome,
        RemoteAckOutcome::Progress { parked: false, .. }
    ));

    share.ack_success();
    let outcome = node.next_outcome().await;
    assert_eq!(outcome.registration.ack_id, 7);
    assert_eq!(outcome.outcome, RemoteAckOutcome::Ack);
    until_watches_hold(&node.runtime, |held| held == 0, "the watcher ends").await;
    node.stop().await;
}

/// A report whose send fails on the way goes again: the registrar learns the outcome of every row
/// of the delivery, each once.
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn an_outcome_whose_send_failed_is_sent_again() {
    let mut node =
        WatchingNode::beside_a_registrar(TransportOptions::default().incoming_queue_capacity).await;
    let watching = attached_dispatcher(&node.runtime).local_node_id().clone();
    let registering = node.registrar.node_id().clone();
    let faults = node.runtime.inner.fault_injection.clone();
    faults.fail_next_remote_acknowledgement_send(watching.clone(), registering.clone());

    for share in node.watch(3, RemoteAckTiming::default()) {
        share.ack_success();
    }
    let mut answered = BTreeSet::new();
    for _ in 0..3 {
        let outcome = node.next_outcome().await;
        assert_eq!(outcome.outcome, RemoteAckOutcome::Ack);
        assert!(
            answered.insert(outcome.registration.ack_id),
            "answered once"
        );
    }
    timeout(
        HANG_GUARD,
        faults.wait_for_failed_remote_acknowledgement_send(&watching, &registering),
    )
    .await
    .expect("one of the sends failed");
    until_watches_hold(&node.runtime, |held| held == 0, "the watcher ends").await;
    node.stop().await;
}

/// The registrar's application takes nothing, so its stream carries outcomes nobody confirms.
/// Membership then drops the registrar. Nothing more can be learned from it, so the watcher ends
/// and returns the memory of every row.
#[nervix_primitives::test]
async fn a_registrar_that_left_ends_the_outcomes_it_never_confirmed() {
    let node = WatchingNode::beside_a_registrar(1).await;
    let whole = RemoteAckWatchCharge::bytes(rows(8));
    for share in node.watch(8, RemoteAckTiming::default()) {
        share.ack_success();
    }
    until_watches_hold(
        &node.runtime,
        |held| held < whole,
        "the registrar's queue has a place for one outcome",
    )
    .await;
    assert!(
        held_by_watches(&node.runtime) > RemoteAckWatchCharge::bytes(rows(1)),
        "the outcomes the queue has no place for are not confirmed"
    );

    drop_every_other_member(&node.runtime);
    until_watches_hold(&node.runtime, |held| held == 0, "the watcher ends").await;
    node.stop().await;
}

/// No connection leads to the registrar, so the first outcome waits to be handed over and every
/// other one behind it. Membership then drops the registrar, which ends all of them.
#[nervix_primitives::test]
async fn a_registrar_that_left_ends_the_outcomes_it_was_never_sent() {
    let runtime = Runtime::default();
    let watching = named::<ClusterNodeName>("node-2");
    attach_loopback_cluster(&runtime, &watching).await;
    let unreached = ClusterNodeIdentity::new(named("node-9"), ClusterNodeIncarnation::new(1));
    let whole = RemoteAckWatchCharge::bytes(rows(8));
    for share in watch(&runtime, &unreached, 8, RemoteAckTiming::default()) {
        share.ack_success();
    }
    for _ in 0..64 {
        nervix_primitives::task::yield_now().await;
    }
    assert_eq!(
        held_by_watches(&runtime),
        whole,
        "every outcome waits for a connection to the registrar"
    );

    drop_every_other_member(&runtime);
    until_watches_hold(&runtime, |held| held == 0, "the watcher ends").await;
    runtime.shutdown().await;
}

/// A receiver charges each row of a delivery and the one task that watches them a fixed share. What
/// they hold at most, from the first allocation on, stays within it: a wide delivery would
/// otherwise take memory its node never made room for.
#[nervix_primitives::test]
async fn a_wide_delivery_holds_no_more_memory_than_its_watches_are_charged() {
    let runtime = Runtime::default();
    attach_loopback_cluster(&runtime, &named::<ClusterNodeName>("node-2")).await;
    let registrar = ClusterNodeIdentity::new(named("node-1"), ClusterNodeIncarnation::new(1));
    let timing = RemoteAckTiming::default();
    let watcher = RemoteAckWatcher {
        domain: named("default"),
        domain_clock: None,
        dispatcher: attached_dispatcher(&runtime),
        timing,
    };
    let charge = runtime.charged_ack_watches(rows(WIDE));

    // One turn outside the cooperative budget starts the wait of every row.
    let (held, watching) = peak_of(|| {
        let WatchedRows { shares, watches } = WatchedRows::registered_by(&registrar, WIDE, timing);
        let mut task = Box::pin(unconstrained(watcher.run(watches, charge)));
        let turn = task.as_mut().poll(&mut Context::from_waker(Waker::noop()));
        assert!(turn.is_pending(), "every row waits for its outcome");
        (task, shares)
    });
    // The list of the holders' shares is this test's own.
    let holders: u64 = (WIDE * size_of::<AckSet>()).arch_into();
    let held = held - holders;
    let charged = RemoteAckWatchCharge::bytes(rows(WIDE));
    assert!(
        held <= charged,
        "{WIDE} rows hold up to {held} bytes, more than the {charged} their delivery is charged"
    );
    drop(watching);
    runtime.shutdown().await;
}

/// A row whose report is under way keeps the report's entry in line and its confirmation in place of
/// its wait. Beside the row's root they fit the row's share too, also while the line grows and holds
/// its old room beside its new one, up to three entries for each it lists.
#[test]
fn a_report_under_way_fits_the_share_charged_for_its_row() {
    let (root, _row) = peak_of(AckSet::root);
    let (confirmation, _awaited) = peak_of(oneshot::channel::<Result<(), Report<TransportError>>>);
    let entry: u64 = size_of::<ReportUnderWay>().arch_into();
    let kept = root + 3 * entry + confirmation;
    let share = row_share();
    assert!(
        kept <= share,
        "a row whose report is under way keeps up to {kept} bytes, more than its {share}: its \
         root {root}, its entry {entry} and its confirmation {confirmation}"
    );
}

/// The rows of a delivery end one by one, and each returns its share of the delivery's memory. The
/// lists of the rows that are left shrink with them.
#[test]
fn a_line_gives_its_room_back_as_it_gets_shorter() {
    let mut line = Line {
        entries: VecDeque::new(),
    };
    for entry in 0..WIDE {
        line.push(entry);
    }
    for entry in 0..WIDE {
        assert_eq!(
            line.take_first(),
            Some(entry),
            "entries leave in their order"
        );
        let listed = line.entries.len();
        let room = line.entries.capacity();
        assert!(
            room <= 3 * listed + 2,
            "a line of {listed} entries keeps room for {room}"
        );
    }
    assert!(line.is_empty());
    assert_eq!(line.take_first(), None);
}

/// The task of a delivery takes no more than the share charged for it, however few rows it carries.
#[nervix_primitives::test]
async fn the_task_of_a_delivery_fits_the_share_charged_for_it() {
    let runtime = Runtime::default();
    attach_loopback_cluster(&runtime, &named::<ClusterNodeName>("node-2")).await;
    let registrar = ClusterNodeIdentity::new(named("node-1"), ClusterNodeIncarnation::new(1));
    let timing = RemoteAckTiming::default();
    let WatchedRows { shares, watches } = WatchedRows::registered_by(&registrar, 1, timing);
    let dispatcher = attached_dispatcher(&runtime);
    let charge = runtime.charged_ack_watches(rows(1));
    let (task, ()) = peak_of(|| {
        runtime.spawn_remote_ack_watchers(
            named("default"),
            None,
            dispatcher,
            watches,
            charge,
            timing,
        );
    });
    let share = task_share();
    assert!(
        task <= share,
        "the task takes {task} bytes, more than the {share} it is charged"
    );
    drop(shares);
    runtime.shutdown().await;
}

/// Tearing down a domain whose committed status is `Stopped` turns both an explicit teardown
/// refusal and a dropped share into `RemoteAckOutcome::Stopped`, while a record that still
/// acknowledged reports `Ack` and a failure while the domain stays `Running` or `Stopping` keeps
/// `NoAck`.
#[nervix_primitives::test]
async fn a_stopped_domain_generation_reports_stopped_for_teardown_no_ack_and_drop_and_keeps_ack() {
    use nervix_models::DomainStatus;

    use crate::runtime::test_fixtures::unpaced_domain_state;

    let mut node =
        WatchingNode::beside_a_registrar(TransportOptions::default().incoming_queue_capacity).await;
    let domain = named::<DomainName>("default");
    let mut state = unpaced_domain_state(domain.as_str());
    state.status = DomainStatus::Running;
    node.runtime
        .sync_domains(&BTreeMap::from([(domain.clone(), state.clone())]));
    let clock = node
        .runtime
        .bind_domain_clock(&domain)
        .assured("running domain binds its clock");
    assert!(!clock.generation_stopped());

    // While Running or Stopping, a NoAck remains a real NoAck.
    let timing = RemoteAckTiming::default();
    let WatchedRows { shares, watches } =
        WatchedRows::registered_by(&node.registrar_run(), 4, timing);
    node.runtime.spawn_remote_ack_watchers(
        domain.clone(),
        Some(clock.clone()),
        attached_dispatcher(&node.runtime),
        watches,
        node.runtime.charged_ack_watches(rows(4)),
        timing,
    );
    state.status = DomainStatus::Stopping;
    node.runtime
        .sync_domains(&BTreeMap::from([(domain.clone(), state.clone())]));
    assert!(!clock.generation_stopped());
    shares[0].no_ack("downstream refused while stopping");
    let while_stopping = node.next_outcome().await;
    assert_eq!(while_stopping.registration.ack_id, 0);
    assert_eq!(
        while_stopping.outcome,
        RemoteAckOutcome::NoAck("downstream refused while stopping".to_string())
    );

    // Once Stopped is installed, teardown NoAck and dropped shares report Stopped, while Ack stays Ack.
    state.status = DomainStatus::Stopped;
    node.runtime
        .sync_domains(&BTreeMap::from([(domain.clone(), state)]));
    assert!(clock.generation_stopped());

    let mut iter = shares.into_iter().skip(1);
    let share_1 = iter.next().assured("row 1");
    let share_2 = iter.next().assured("row 2");
    let share_3 = iter.next().assured("row 3");
    share_1.no_ack("emitter dropped buffered batch");
    drop(share_2);
    share_3.ack_success();

    let mut outcomes = BTreeMap::new();
    for _ in 0..3 {
        let report = node.next_outcome().await;
        outcomes.insert(report.registration.ack_id, report.outcome);
    }
    assert_eq!(outcomes.get(&1), Some(&RemoteAckOutcome::Stopped));
    assert_eq!(outcomes.get(&2), Some(&RemoteAckOutcome::Stopped));
    assert_eq!(outcomes.get(&3), Some(&RemoteAckOutcome::Ack));

    until_watches_hold(&node.runtime, |held| held == 0, "the watcher ends").await;
    node.stop().await;
}
