//! Relay boundary tests for the acknowledgement liveness of a delivery to another node.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests that a delivery to another node reports its records alive while it
//!   waits, before the receiving node admits it and takes over the reports, and which records of a
//!   batch that goes in parts are reported between two of them, also once the rest stays here.
//! - **Depends on.** The runtime relay boundary, authenticated loopback transports between two nodes
//!   and the runtime test fixtures.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use futures_util::FutureExt as _;
use nervix_interconnect::{RelayPayload, TransportOptions};
use nervix_models::{AckMode, ParseAsType, RelayName};
use nervix_primitives::{
    task::{JoinHandle, spawn, unconstrained},
    time::{sleep, timeout},
};
use nervix_relay_channel::TryTake;

use super::*;
use crate::{
    runtime::{
        remote_ack_owner::ReservedPosition,
        test_fixtures::{
            commit_remote_ack_alive_interval,
            delivering_nodes::{
                DeliveringNode, HANG_GUARD, LeavingBatch, ReceivingRun, small_relay_memory,
            },
        },
    },
    runtime_ack::{AckCompletion, AckOutcome, AckProgress, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// The boundary on `node-1` of a relay whose owner runs on the node `owner` and whose attached reader
/// runs on `node-2`.
fn relay_read_on_node_2(
    owner: &str,
    dispatcher: StdArc<RemoteDispatcher>,
) -> RelayBoundaryServices {
    let mut elsewhere = RemoteRuntimeConsumers::default();
    elsewhere.add(
        Some(&named("node-2")),
        &test_reader("consumer"),
        AckMode::Attached,
        ReadUnits::Every,
    );
    let services = RelayBoundaryServices::new(
        RelayBoundaryFanout::unparametrized_with_capacity(NonZeroUsize::MIN),
        &elsewhere,
        Some(dispatcher),
        RelayPartitioning::Whole,
        Arc::new(crate::runtime_ack::AckRootTracker::default()),
    );
    services.replace_owner_routes(
        &RelayOwnerRoutes::single(named(owner)),
        RouteChange::Planned,
    );
    services
}

/// A relay on `node-1` whose attached reader runs on `node-2`, and a transport that sends nothing
/// any more, so that a delivery fails once it starts and not before.
struct StoppedTransport {
    runtime: Runtime,
    domain: DomainName,
    relay: RelayName,
    services: RelayBoundaryServices,
}

impl StoppedTransport {
    /// The relay on `runtime`, whose owner runs on the node `owner`.
    async fn of_relay_owned_by(owner: &str, runtime: Runtime) -> Self {
        attach_loopback_cluster(&runtime, &named("node-1")).await;
        let dispatcher = runtime
            .inner
            .remote_dispatcher
            .load_full()
            .assured("the loopback cluster installs its dispatcher");
        dispatcher
            .interconnect
            .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
            .await;
        Self {
            runtime,
            domain: domain("default"),
            relay: named("orders"),
            services: relay_read_on_node_2(owner, dispatcher),
        }
    }

    async fn send(&self, batch: &RelayRecordBatch) -> RelayDispatchResult {
        self.runtime
            .ingest_stream_boundary_message(&self.domain, &self.relay, &self.services, batch)
            .await
    }

    /// Takes every place in which the records of a delivery wait for their answers, so that each
    /// delivery waits for one.
    async fn take_every_place(&self) -> Vec<ReservedPosition<'_>> {
        let dispatcher = self
            .services
            .remote_dispatcher
            .as_ref()
            .assured("the fixture gives its relay a dispatcher");
        let mut places = Vec::new();
        loop {
            // A fresh turn of the scheduler, so its budget never hides a place that is free.
            nervix_primitives::task::yield_now().await;
            match dispatcher.registry.reserve_records().now_or_never() {
                Some(place) => {
                    places.push(place.expect("no delivery of this node used its places up"));
                }
                None => return places,
            }
        }
    }
}

fn one_row_batch(acks: AckSet) -> RelayRecordBatch {
    RelayRecordBatch::single(
        test_schema(&[("value", ParseAsType::I64)]),
        None,
        test_runtime_row([("value".into(), RuntimeValue::I64(1))]),
        acks,
    )
    .assured("the fixture batch carries one valid I64 row")
}

/// A delivery to the relay's owner holds its records until the owner admits them, and the owner
/// reports them only from then on, so the delivering node reports them alive while the delivery
/// waits. Here it waits at the relay's dispatch gate, as it does while the relay's owner moves.
#[nervix_primitives::test(start_paused = true)]
async fn a_delivery_to_the_relay_owner_reports_its_records_alive_while_it_waits() {
    let stopped = StoppedTransport::of_relay_owned_by("node-2", Runtime::default()).await;
    let hold = stopped.services.fanout.engage_hold(
        None,
        RelayHold::Entries,
        Instant::now() + Duration::from_secs(60),
        "relay owner is moving",
    );
    let (acks, mut completion) = AckSet::root();
    let batch = one_row_batch(acks);
    let beat = stopped.services.remote_ack_timing.ack_alive_interval();
    let mut delivery = std::pin::pin!(stopped.send(&batch));

    for interval in 1..=3 {
        let progress = nervix_primitives::select! {
            biased;
            _ = &mut delivery => panic!("the delivery waits at the engaged dispatch gate"),
            progress = timeout(beat * 2, completion.wait_for_progress()) => {
                progress
            }
        };
        let Ok(progress) = progress else {
            panic!("the delivery held through interval {interval} reports its record alive");
        };
        assert_eq!(progress, AckProgress::Alive);
    }

    drop(hold);
    delivery
        .await
        .expect_err("the stopped transport fails the delivery");
    assert!(matches!(completion.wait().await, AckOutcome::NoAck(_)));
}

/// A delivery to an attached consumer on another node holds its records until that node admits
/// them, and that node reports them only from then on, so the node that has the batch reports them
/// alive while the delivery waits. Here it waits for the place its records are stored in.
#[nervix_primitives::test(start_paused = true)]
async fn a_delivery_to_a_remote_consumer_reports_its_records_alive_while_it_waits() {
    let stopped = StoppedTransport::of_relay_owned_by("node-1", Runtime::default()).await;
    let places = stopped.take_every_place().await;
    let (acks, mut completion) = AckSet::root();
    stopped
        .send(&one_row_batch(acks.clone()))
        .await
        .expect("the relay takes the batch");
    acks.ack_success();
    let beat = stopped.services.remote_ack_timing.ack_alive_interval();

    for interval in 1..=3 {
        let Ok(progress) = timeout(beat * 2, completion.wait_for_progress()).await else {
            panic!("the delivery held through interval {interval} reports its record alive");
        };
        assert_eq!(progress, AckProgress::Alive);
    }

    drop(places);
    assert!(matches!(completion.wait().await, AckOutcome::NoAck(_)));
}

/// The delivering node reports a held delivery's records alive at the cluster's committed
/// `REMOTE_ACK_ALIVE_INTERVAL`, the interval the receiving node reports them at once it has admitted
/// them, rather than at the parameter's default.
#[nervix_primitives::test(start_paused = true)]
async fn a_held_delivery_reports_its_records_alive_at_the_committed_alive_interval() {
    let runtime = Runtime::default();
    let committed = Duration::from_millis(300);
    commit_remote_ack_alive_interval(&runtime, committed);
    let stopped = StoppedTransport::of_relay_owned_by("node-1", runtime).await;
    let places = stopped.take_every_place().await;
    let (acks, mut completion) = AckSet::root();
    let started = Instant::now();
    stopped
        .send(&one_row_batch(acks.clone()))
        .await
        .expect("the relay takes the batch");
    acks.ack_success();

    for beat in 1..=2_u32 {
        assert_eq!(completion.wait_for_progress().await, AckProgress::Alive);
        assert!(
            started.elapsed() >= committed * beat,
            "beat {beat} of the held delivery came {:?} after it started, before {beat} committed \
             alive intervals of {committed:?}",
            started.elapsed(),
        );
    }

    drop(places);
    assert!(matches!(completion.wait().await, AckOutcome::NoAck(_)));
}

/// The rows of a batch whose records take more than all the relay memory of its node, so that it goes
/// to another node in parts, each once the one before it was answered.
const ROWS_IN_PARTS: usize = 2_000;

/// A batch of [`ROWS_IN_PARTS`] rows on its way from `node-1` to `node-2`, which admitted the first part
/// and has yet to answer it. Its producer answers its own share of the rows once the batch is in the
/// relay, as every producer does.
struct BetweenTwoParts {
    node: DeliveringNode,
    services: Arc<RelayBoundaryServices>,
    receiver: ReceivingRun,
    first: RelayPayload,
    completions: Vec<AckCompletion>,
    producer: JoinHandle<()>,
}

impl BetweenTwoParts {
    /// The batch on its way to a relay whose owner runs on the node `owner` and whose attached reader
    /// runs on `node-2`.
    async fn of_relay_owned_by(owner: &str) -> Self {
        let node = DeliveringNode::start_with(small_relay_memory()).await;
        commit_remote_ack_alive_interval(&node.runtime, Duration::from_millis(100));
        let mut receiver = node
            .run_of(&named("node-2"), TransportOptions::default())
            .await;
        let services = Arc::new(relay_read_on_node_2(owner, node.dispatcher.clone()));
        let (leaving, completions) = LeavingBatch::acknowledged(ROWS_IN_PARTS, 1);
        let batch = leaving.records;
        let runtime = node.runtime.clone();
        let relay = services.clone();
        let producer = spawn(async move {
            runtime
                .ingest_stream_boundary_message(
                    &domain("default"),
                    &named("orders"),
                    &relay,
                    &batch,
                )
                .await
                .expect("no part of the batch is refused");
            batch.ack_success();
        });
        let first = receiver.admit_next().await;
        assert!(first.metadata.len() < ROWS_IN_PARTS);
        Self {
            node,
            services,
            receiver,
            first,
            completions,
            producer,
        }
    }

    /// Whether `node-1` reported the row `row` alive since this was last asked.
    fn reported(&mut self, row: usize) -> bool {
        let progress = unconstrained(self.completions[row].wait_for_progress()).now_or_never();
        match progress {
            Some(progress) => {
                assert_eq!(progress, AckProgress::Alive);
                true
            }
            None => false,
        }
    }

    /// Waits until `node-1` reported the row `row` alive three more times.
    async fn until_reported_again(&mut self, row: usize) {
        for _ in 0..3 {
            let progress = timeout(HANG_GUARD, self.completions[row].wait_for_progress())
                .await
                .expect("the node reports the row alive");
            assert_eq!(progress, AckProgress::Alive);
        }
    }

    /// `node-2` answers the first part, takes the others and answers them too, and every source hears
    /// of its row.
    async fn finish(mut self) {
        self.node.complete_rows(&self.first.acks);
        let mut rows = self.first.metadata.len();
        while rows < ROWS_IN_PARTS {
            nervix_primitives::task::consume_budget().await;
            let part = self.receiver.admit_next().await;
            self.node.complete_rows(&part.acks);
            rows += part.metadata.len();
        }
        timeout(HANG_GUARD, self.producer)
            .await
            .expect("the relay takes the whole batch")
            .expect("the producer's task joins");
        for completion in self.completions {
            assert_eq!(completion.wait().await, AckOutcome::Ack);
        }
        self.receiver.stop().await;
    }
}

/// A receiver speaks for a forwarded row from its admission on, and this node has no share of the row
/// left but the record that waits for its answer. So between two parts of a batch this node reports
/// only the rows no part has delivered yet. If it spoke for the others too, a row that is stuck at
/// the receiver would never reach its source's `ACK TIMEOUT`.
#[nervix_primitives::test]
async fn between_two_parts_a_forwarded_batch_reports_only_the_rows_nobody_admitted() {
    let mut batch = BetweenTwoParts::of_relay_owned_by("node-1").await;
    timeout(HANG_GUARD, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            // The node learns of the admission a moment after the receiver decided it, and may have
            // reported the part once more until then.
            batch.reported(0);
            batch.until_reported_again(ROWS_IN_PARTS - 1).await;
            if !batch.reported(0) {
                return;
            }
        }
    })
    .await
    .expect("the node leaves the admitted rows to their receiver");
    batch.finish().await;
}

/// The producer of a batch answers its own share of every row once the whole batch is in the relay.
/// Until then nobody but this node can speak for that share, so between two parts it also reports the
/// rows that the relay's owner admitted, and those the owner is done with.
#[nervix_primitives::test]
async fn between_two_parts_a_batch_on_its_way_to_the_relay_owner_reports_every_row() {
    let mut batch = BetweenTwoParts::of_relay_owned_by("node-2").await;
    let (_, answered) = batch
        .first
        .acks
        .split_last()
        .expect("a part of the batch has rows");
    batch.node.complete_rows(answered);
    for row in [0, ROWS_IN_PARTS - 1] {
        // What the node reported before the owner answered.
        batch.reported(row);
        batch.until_reported_again(row).await;
    }
    batch.finish().await;
}

/// The unit of a batch's relay moves to this node after its former owner took a part of the batch,
/// and the rest waits here for the relay's one place. The producer answers its own share of every
/// row only once the rest has that place. Until then nobody else speaks for the rows the former
/// owner is done with, so this node reports them beside the others.
#[nervix_primitives::test]
async fn a_batch_whose_unit_moves_here_reports_every_row_while_the_rest_waits_for_a_place() {
    let mut batch = BetweenTwoParts::of_relay_owned_by("node-2").await;
    let bound = batch
        .services
        .bind_part(&None, None)
        .expect("an undivided relay has one part for every batch");
    let TryTake::Reserved(place) = bound.part().try_take_turn() else {
        panic!("no batch took the relay's place on this node yet");
    };
    batch.services.replace_owner_routes(
        &RelayOwnerRoutes::single(named("node-1")),
        RouteChange::Planned,
    );
    timeout(HANG_GUARD, async {
        while bound.part().usage().waiting == 0 {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the rest of the batch follows its unit and waits for the place here");
    batch.node.complete_rows(&batch.first.acks);

    for row in [0, ROWS_IN_PARTS - 1] {
        // What the node reported while the batch was on its way to the former owner.
        batch.reported(row);
        batch.until_reported_again(row).await;
    }
    drop(place);
    batch.finish().await;
}
