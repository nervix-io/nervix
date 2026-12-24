//! Relay boundary tests for the acknowledgement liveness of a delivery to another node.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests that a delivery to another node reports its records alive while it
//!   waits, before the receiving node admits it and takes over the reports.
//! - **Depends on.** The runtime relay boundary and its test fixtures.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use futures_util::FutureExt as _;
use nervix_models::{AckMode, ParseAsType, RelayName};
use nervix_primitives::time::timeout;

use super::*;
use crate::{
    runtime::{
        remote_ack_owner::ReservedPosition, test_fixtures::commit_remote_ack_alive_interval,
    },
    runtime_ack::{AckOutcome, AckProgress, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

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
        Self {
            runtime,
            domain: domain("default"),
            relay: named("orders"),
            services,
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
