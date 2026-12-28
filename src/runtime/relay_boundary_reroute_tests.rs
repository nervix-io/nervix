//! Relay boundary tests for a delivery whose unit's route changes before it reaches the owner.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests that a delivery a route change retires before the owner it named
//!   admitted it follows the unit to its new owner, from the ingest path and from a relay producer,
//!   whether nothing of it reached that owner or a live one held it undecided, that one the owner
//!   admitted does not, that a producer whose own branch ended fails such a delivery instead, and
//!   that a delivery whose owner left before it was handed the batch waits, holding no dispatch
//!   gate, for the route that replaces that owner or for the owner's return, and fails only when its
//!   admission bound passes or its node is stopping.
//! - **Depends on.** The runtime relay boundary, a loopback cluster, authenticated loopback
//!   transports between two nodes and the runtime test fixtures.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeSet, net::SocketAddr, time::Duration};

use nervix_execution::Executor;
use nervix_interconnect::{
    Envelope, IncomingEnvelopes, PoolClass, ReceivedEnvelope, RelayAdmission,
    RelayAdmissionDecision, RelayPayload, Transport, TransportOptions,
};
use nervix_models::{AckMode, ClusterNodeName, NodeEndpoint, ParseAsType, RelayName};
use nervix_primitives::{
    sync::Arc,
    time::{sleep, timeout},
};

use super::*;
use crate::{
    application::test_fixtures::{TestCertificateAuthority, test_teardown_ceiling},
    runtime::{
        remote_dispatch::RemoteDispatchError,
        test_fixtures::{
            attach_loopback_cluster_over, connect_transports, receiver_run::ReceiverRun,
        },
    },
    runtime_ack::{AckCompletion, AckOutcome, AckSet},
};

/// Scheduler-independent hang guard for event-driven observations.
pub(super) const HANG_GUARD: Duration = Duration::from_secs(30);

/// The committed runtime revision that installed the route which names `node-2`.
const FORMER_ROUTE_REVISION: u64 = 3;

/// A runtime on a loopback cluster of one node, `node-1`, with domain `default`, and the boundary
/// of its relay `orders`, whose single unit `node-2` owns. Nothing routes to `node-2`, as nothing
/// routes to a node that stopped.
async fn runtime_forwarding_to_a_departed_owner() -> (Runtime, Arc<RelayBoundaryServices>) {
    let runtime = Runtime::default();
    attach_loopback_cluster(&runtime, &named("node-1")).await;
    let services = orders_owned_by_node_2(&runtime);
    (runtime, services)
}

/// The boundary of relay `orders` in domain `default` on `runtime`, which belongs to a cluster. Its
/// single unit is owned by `node-2`.
pub(super) fn orders_owned_by_node_2(runtime: &Runtime) -> Arc<RelayBoundaryServices> {
    install_unpaced_test_domain(runtime, &domain("default"));
    let dispatcher = runtime
        .inner
        .remote_dispatcher
        .load_full()
        .assured("attaching the loopback cluster attaches the dispatcher");
    let services = Arc::new(RelayBoundaryServices::new(
        RelayBoundaryFanout::direct_with_capacity(STUPID_CHANNEL_CAPACITY_REMOVE_ME),
        0,
        0,
        Vec::new(),
        Some(dispatcher),
        RelayPartitioning::Whole,
        Arc::new(crate::runtime_ack::AckRootTracker::default()),
    ));
    services.replace_owner_routes(
        RelayOwnerRoutes::single(named::<ClusterNodeName>("node-2"))
            .at_revision(Some(FORMER_ROUTE_REVISION)),
    );
    services
}

/// A runtime on `node-1`, and the boundary of its relay `orders`, as
/// [`runtime_forwarding_to_a_departed_owner`] has them, whose owner `node-2` is live and answers.
async fn runtime_forwarding_to_a_live_owner()
-> (Runtime, Arc<RelayBoundaryServices>, LiveFormerOwner) {
    node_forwarding_to_a_live_owner(Executor::default()).await
}

/// What [`runtime_forwarding_to_a_live_owner`] returns, for a `node-1` with the capacities of
/// `forwarding`.
pub(super) async fn node_forwarding_to_a_live_owner(
    forwarding: Executor,
) -> (Runtime, Arc<RelayBoundaryServices>, LiveFormerOwner) {
    let authority = TestCertificateAuthority::generate();
    let loopback = SocketAddr::from(([127, 0, 0, 1], 0));
    let local = named::<ClusterNodeName>("node-1");
    let (transport, mut answers) = authority
        .interconnect_at(
            "test",
            &local,
            loopback,
            TransportOptions::default(),
            forwarding.clone(),
        )
        .await;
    let runtime = Runtime::with_executor(forwarding);
    attach_loopback_cluster_over(&runtime, &local, transport.clone()).await;

    let former = named::<ClusterNodeName>("node-2");
    let (former_transport, received) = authority
        .interconnect_at(
            "test",
            &former,
            loopback,
            TransportOptions::default(),
            Executor::default(),
        )
        .await;
    former_transport.register_outbound_target(local, NodeEndpoint::from(transport.local_addr()));
    transport.register_outbound_target(former, NodeEndpoint::from(former_transport.local_addr()));

    // Hands the runtime the outcomes and the batches its transport receives, as its node's
    // application does.
    let receiving = runtime.clone();
    nervix_primitives::task::spawn(async move {
        while let Some(received) = answers.recv().await {
            nervix_primitives::task::consume_budget().await;
            match received.envelope {
                Envelope::Ack(resolution) => receiving.handle_remote_ack_resolution(resolution),
                Envelope::RelayPayload(payload) => {
                    let admission = received
                        .relay_admission
                        .expect("a relay batch arrives with its admission");
                    let mut routing = receiving
                        .domain_routing_cache(&payload.domain)
                        .expect("a node that is sent a batch installed the batch's domain");
                    let receiving = receiving.clone();
                    nervix_primitives::task::spawn(async move {
                        receiving
                            .handle_remote_stream(payload, admission, &mut routing)
                            .await
                            .discarded(
                                "the node answers the batch's sender for each row it refuses",
                            );
                    });
                }
                Envelope::Control(_) => {}
            }
        }
    });
    let services = orders_owned_by_node_2(&runtime);
    let former = LiveFormerOwner {
        transport: former_transport,
        received,
    };
    (runtime, services, former)
}

/// `node-2`, which owns the relay's unit until a change moves it. It is live and takes in what it
/// is sent, and it decides nothing about it on its own, as a node that runs no graph does.
pub(super) struct LiveFormerOwner {
    pub(super) transport: Transport,
    pub(super) received: IncomingEnvelopes,
}

/// A batch a node holds, and the admission it has not decided.
pub(super) struct HeldBatch {
    pub(super) payload: RelayPayload,
    pub(super) admission: RelayAdmission,
}

impl HeldBatch {
    /// The batch that `received`, which a node's transport handed its application, carries.
    pub(super) fn of(received: ReceivedEnvelope) -> Self {
        let Envelope::RelayPayload(payload) = received.envelope else {
            panic!("only relay batches reach the node's application here");
        };
        let admission = received
            .relay_admission
            .expect("a relay batch arrives with its admission");
        Self { payload, admission }
    }
}

impl LiveFormerOwner {
    /// Waits until the node holds the next batch forwarded to it.
    async fn hold_next(&mut self) -> HeldBatch {
        let received = timeout(HANG_GUARD, self.received.recv())
            .await
            .expect("the owner on the installed route receives the batch")
            .expect("the transport keeps its application queue");
        HeldBatch::of(received)
    }

    /// Asserts that nothing more reached the node, and stops it.
    pub(super) async fn stop_with_nothing_more(mut self) {
        assert!(
            self.received.try_recv().is_err(),
            "the batch reaches the former owner once"
        );
        self.transport.shutdown(test_teardown_ceiling()).await;
    }
}

fn acknowledged_batch() -> (RelayRecordBatch, AckSet, AckCompletion) {
    let (acks, completion) = AckSet::root();
    let mut batch = quiesce_test_batch();
    batch.acks = vec![acks.clone()].into();
    (batch, acks, completion)
}

/// A producer of relay `orders` on this node, as a processor or reingestor holds one, whose own
/// branch ends when `lifetime` is cancelled.
pub(super) fn relay_producer(
    runtime: &Runtime,
    services: &Arc<RelayBoundaryServices>,
    lifetime: &CancellationToken,
) -> ConcreteRelayRuntime {
    ConcreteRelayRuntime::new(ConcreteRelayRuntimeBuild {
        key: None,
        runtime: runtime.clone(),
        domain: domain("default"),
        relay: named("orders"),
        services: services.clone(),
        delivery_lifetime: lifetime.clone(),
        executor: runtime.executor().clone(),
    })
}

/// The forced recovery installation that moves the relay's unit from `node-2` to this node,
/// `node-1`, once it has begun: it holds the unit's dispatch gate and has retired the route that
/// names `node-2`, and it has not yet published the route that replaces it.
pub(super) struct FailoverInstallation {
    route: RelayOwnerRoutes,
    gate: RelayDispatchGateLease,
}

impl FailoverInstallation {
    pub(super) fn begin(services: &RelayBoundaryServices) -> Self {
        let route = RelayOwnerRoutes::single(named::<ClusterNodeName>("node-1"));
        let gate = RelayDispatchGateLease::engage(
            services.fanout.dispatch_gate(),
            Instant::now() + Duration::from_secs(30),
            "forced recovery installs the unit's new route",
        );
        services.fence_routing_change(&route, &[], &BTreeSet::new());
        Self { route, gate }
    }

    /// Waits, as the installation does before it swaps the unit's owner, until no delivery holds a
    /// dispatch permit of the gate. `expectation` says why the deliveries release their permits
    /// within a second.
    pub(super) async fn wait_quiescent(&mut self, expectation: &str) {
        let fenced = timeout(Duration::from_secs(1), self.gate.wait_quiescent())
            .await
            .expect(expectation);
        assert!(fenced, "the installation's fence completes");
    }

    /// Starts the unit's owner on this node with one attached runtime consumer, then publishes the
    /// route that names this node and releases the gate.
    pub(super) fn complete(
        self,
        runtime: &Runtime,
        services: &Arc<RelayBoundaryServices>,
    ) -> NewOwner {
        let consumer = RelayRuntimeFanIn::new(
            services
                .fanout
                .runtime_consumer_receiver_for_mode(AckMode::Attached),
        );
        let task = runtime
            .spawn_relay_owner_task(
                &domain("default"),
                &named("orders"),
                Unit::SINGLE,
                services.clone(),
                None,
            )
            .expect("a whole relay schedules its single unit");
        services.replace_owner_routes(self.route);
        drop(self.gate);
        NewOwner { consumer, task }
    }
}

/// The unit's owner on this node once the failover installed it, and the runtime consumer attached
/// to it.
pub(super) struct NewOwner {
    pub(super) consumer: RelayRuntimeFanIn,
    task: RelayOwnerTask,
}

impl NewOwner {
    /// Asserts that the forwarded batch reaches the consumer exactly once and that its record, whose
    /// source share the test holds as `acks`, succeeds through this owner alone.
    async fn assert_delivers_once(&mut self, acks: AckSet, completion: AckCompletion) {
        acks.ack_success();
        let delivered = timeout(HANG_GUARD, self.consumer.recv())
            .await
            .expect("the new owner fans the batch out")
            .expect("the consumer stays attached");
        assert_eq!(delivered.batch.batch().num_rows(), 1);
        for ack in delivered.acks.iter() {
            ack.ack_success();
        }
        assert_eq!(
            timeout(HANG_GUARD, completion.wait())
                .await
                .expect("the record's acknowledgement completes"),
            AckOutcome::Ack,
            "the record succeeds through its new owner alone"
        );
        self.assert_receives_nothing_more("the batch reaches its consumer exactly once")
            .await;
    }

    pub(super) async fn assert_receives_nothing_more(&mut self, expectation: &str) {
        sleep(Duration::from_secs(1)).await;
        assert!(
            matches!(self.consumer.try_recv(), RelayTryRecv::Empty),
            "{expectation}"
        );
    }

    pub(super) async fn stop(self) {
        self.task
            .stop(crate::runtime::TaskStopWait::Finish {
                report_after: Duration::from_secs(1),
            })
            .await
            .expect("the relay owner stops");
    }
}

/// A forced failover moves a relay unit away from a node that stopped while this node is still
/// delivering a batch to it. Installing the new route retires the delivery's channel. Nothing of
/// the delivery reached the stopped owner, so the installation does not wait on that owner, and
/// the batch goes exactly once to the owner the new route names, here this node.
#[nervix_primitives::test(start_paused = true)]
async fn a_batch_forwarded_to_a_departed_owner_follows_the_route_that_replaces_it() {
    let (runtime, services) = runtime_forwarding_to_a_departed_owner().await;
    let domain = domain("default");
    let relay = named::<RelayName>("orders");
    let (batch, acks, completion) = acknowledged_batch();
    let forward = nervix_primitives::task::spawn({
        let runtime = runtime.clone();
        let services = services.clone();
        async move {
            runtime
                .ingest_stream_boundary_message(
                    &domain,
                    &relay,
                    &services,
                    &batch,
                    runtime.executor(),
                    OwnerEntry::Produced,
                )
                .await
        }
    });
    // The delivery now holds its dispatch permits and waits for a connection to `node-2`.
    sleep(Duration::from_millis(100)).await;
    assert!(
        !forward.is_finished(),
        "a delivery to an owner nothing routes to keeps trying within its no-progress bound"
    );

    let mut installation = FailoverInstallation::begin(&services);
    installation
        .wait_quiescent(
            "the retired delivery releases its dispatch permits at once instead of asking the \
             stopped owner to cancel it",
        )
        .await;
    let mut new_owner = installation.complete(&runtime, &services);

    timeout(Duration::from_secs(5), forward)
        .await
        .expect("the delivery ends once the new route is in force")
        .expect("the delivery task joins")
        .expect("the unit's new owner admits the batch");
    new_owner.assert_delivers_once(acks, completion).await;
    new_owner.stop().await;
}

/// The same failover for a producer of the relay on this node, as a processor or reingestor holds
/// one: its delivery follows the unit to the owner on the new route as well.
#[nervix_primitives::test(start_paused = true)]
async fn a_produced_batch_forwarded_to_a_departed_owner_follows_the_route_that_replaces_it() {
    let (runtime, services) = runtime_forwarding_to_a_departed_owner().await;
    let lifetime = CancellationToken::new();
    let mut producer = relay_producer(&runtime, &services, &lifetime);
    let (batch, acks, completion) = acknowledged_batch();
    let forward =
        nervix_primitives::task::spawn(async move { producer.dispatch_boundary(&batch).await });
    // The delivery now holds its dispatch permits and waits for a connection to `node-2`.
    sleep(Duration::from_millis(100)).await;
    assert!(
        !forward.is_finished(),
        "a delivery to an owner nothing routes to keeps trying within its no-progress bound"
    );

    let mut installation = FailoverInstallation::begin(&services);
    installation
        .wait_quiescent(
            "the producer's retired delivery releases its dispatch permits at once instead of \
             asking the stopped owner to cancel it",
        )
        .await;
    let mut new_owner = installation.complete(&runtime, &services);

    timeout(Duration::from_secs(5), forward)
        .await
        .expect("the delivery ends once the new route is in force")
        .expect("the delivery task joins")
        .expect("the unit's new owner admits the batch");
    new_owner.assert_delivers_once(acks, completion).await;
    new_owner.stop().await;
}

/// A producer whose own branch ends while the failover holds its delivery fails the delivery's
/// rows for its source to retry, as the end of its branch fails its other work still waiting for
/// admission, rather than handing them to the unit's new owner.
#[nervix_primitives::test(start_paused = true)]
async fn a_producer_that_ends_during_the_failover_fails_its_forwarded_rows() {
    let (runtime, services) = runtime_forwarding_to_a_departed_owner().await;
    let lifetime = CancellationToken::new();
    let mut producer = relay_producer(&runtime, &services, &lifetime);
    let (batch, _acks, completion) = acknowledged_batch();
    let forward =
        nervix_primitives::task::spawn(async move { producer.dispatch_boundary(&batch).await });
    // The delivery now holds its dispatch permits and waits for a connection to `node-2`.
    sleep(Duration::from_millis(100)).await;
    assert!(
        !forward.is_finished(),
        "a delivery to an owner nothing routes to keeps trying within its no-progress bound"
    );

    let mut installation = FailoverInstallation::begin(&services);
    lifetime.cancel();
    installation
        .wait_quiescent(
            "the ended producer's delivery releases its dispatch permits at once instead of \
             asking the stopped owner to cancel it",
        )
        .await;
    let mut new_owner = installation.complete(&runtime, &services);

    let unadmitted = timeout(Duration::from_secs(5), forward)
        .await
        .expect("the delivery ends with its producer")
        .expect("the delivery task joins")
        .expect_err("a producer whose branch ended fails its rows");
    assert_eq!(unadmitted.rows.batch.batch().num_rows(), 1);
    assert!(
        matches!(completion.wait().await, AckOutcome::NoAck(_)),
        "the record fails for its source to retry"
    );
    new_owner
        .assert_receives_nothing_more("the new owner never receives rows of a producer that ended")
        .await;
    new_owner.stop().await;
}

/// A change can move a relay unit away from an owner that is live, as it moves the work of a node
/// that runs no graph. That owner holds the batch it was sent and never admits it. Installing the
/// new route ends the delivery, the former owner confirms that it admitted nothing, and the batch
/// goes exactly once to the owner the new route names, here this node. The delivery named the
/// revision that installed the route it had followed.
#[nervix_primitives::test]
async fn a_batch_a_live_owner_never_admitted_follows_the_route_that_replaces_it() {
    let (runtime, services, mut former) = runtime_forwarding_to_a_live_owner().await;
    let (batch, acks, completion) = acknowledged_batch();
    let forward = spawn_forward(&runtime, &services, batch);
    let held = former.hold_next().await;
    assert_eq!(
        held.payload.route,
        RelayPayloadRoute::Ingress {
            installed_by: Some(FORMER_ROUTE_REVISION),
        }
    );

    let mut installation = FailoverInstallation::begin(&services);
    assert!(
        installation.gate.wait_quiescent().await,
        "the former owner confirms that it admitted nothing, so the delivery releases its \
         dispatch permits"
    );
    assert_eq!(held.admission.admit(), RelayAdmissionDecision::Cancelled);
    let mut new_owner = installation.complete(&runtime, &services);

    timeout(HANG_GUARD, forward)
        .await
        .expect("the delivery ends once the new route is in force")
        .expect("the delivery task joins")
        .expect("the unit's new owner admits the batch");
    new_owner.assert_delivers_once(acks, completion).await;
    new_owner.stop().await;
    former.stop_with_nothing_more().await;
}

/// The former owner can have admitted the batch when the new route ends its delivery, with its
/// outcome still on the way. It then answers the cancellation with that admission, and the batch
/// goes to no second owner.
#[nervix_primitives::test]
async fn a_batch_a_live_owner_admitted_does_not_follow_the_route_that_replaces_it() {
    let (runtime, services, mut former) = runtime_forwarding_to_a_live_owner().await;
    let (batch, _acks, _completion) = acknowledged_batch();
    let forward = spawn_forward(&runtime, &services, batch);
    let held = former.hold_next().await;
    assert_eq!(held.admission.admit(), RelayAdmissionDecision::Admitted);

    let mut installation = FailoverInstallation::begin(&services);
    assert!(
        installation.gate.wait_quiescent().await,
        "the former owner answers that it admitted the batch, so the delivery releases its \
         dispatch permits"
    );
    let mut new_owner = installation.complete(&runtime, &services);

    timeout(HANG_GUARD, forward)
        .await
        .expect("the delivery ends with the former owner's answer")
        .expect("the delivery task joins")
        .expect("the former owner admitted the batch");
    new_owner
        .assert_receives_nothing_more("a batch one owner admitted reaches no second owner")
        .await;
    new_owner.stop().await;
    former.stop_with_nothing_more().await;
}

/// A producer whose own branch ends while a live owner holds its batch undecided fails the batch's
/// rows for their source to retry, as it does when nothing of the batch reached an owner.
#[nervix_primitives::test]
async fn a_producer_that_ends_fails_the_rows_a_live_owner_never_admitted() {
    let (runtime, services, mut former) = runtime_forwarding_to_a_live_owner().await;
    let lifetime = CancellationToken::new();
    let mut producer = relay_producer(&runtime, &services, &lifetime);
    let (batch, _acks, completion) = acknowledged_batch();
    let forward =
        nervix_primitives::task::spawn(async move { producer.dispatch_boundary(&batch).await });
    let held = former.hold_next().await;

    let mut installation = FailoverInstallation::begin(&services);
    lifetime.cancel();
    assert!(
        installation.gate.wait_quiescent().await,
        "the former owner confirms that it admitted nothing, so the delivery releases its \
         dispatch permits"
    );
    assert_eq!(held.admission.admit(), RelayAdmissionDecision::Cancelled);
    let mut new_owner = installation.complete(&runtime, &services);

    let unadmitted = timeout(HANG_GUARD, forward)
        .await
        .expect("the delivery ends with its producer")
        .expect("the delivery task joins")
        .expect_err("a producer whose branch ended fails its rows");
    assert_eq!(unadmitted.rows.batch.batch().num_rows(), 1);
    assert!(
        matches!(completion.wait().await, AckOutcome::NoAck(_)),
        "the record fails for its source to retry"
    );
    new_owner
        .assert_receives_nothing_more("the new owner never receives rows of a producer that ended")
        .await;
    new_owner.stop().await;
    former.stop_with_nothing_more().await;
}

/// An owner that decodes a batch only after its delivery was cancelled answers for none of the
/// batch's records: it starts no watch of them. The batch has gone to another owner by then, and a
/// watch here would fail records that owner took in.
#[nervix_primitives::test]
async fn an_owner_watches_no_record_of_a_batch_it_never_admitted() {
    let (runtime, services, mut former) = runtime_forwarding_to_a_live_owner().await;
    let former_runtime = Runtime::default();
    attach_loopback_cluster_over(&former_runtime, &named("node-2"), former.transport.clone()).await;
    let (batch, _acks, _completion) = acknowledged_batch();
    let former_services = test_relay_boundary_services();
    former_services.replace_owner_routes(
        RelayOwnerRoutes::single(named::<ClusterNodeName>("node-2"))
            .at_revision(Some(FORMER_ROUTE_REVISION)),
    );
    let relay = named::<RelayName>("orders");
    install_test_domain_execution(
        &former_runtime,
        &domain("default"),
        Vec::new(),
        DomainRoutingSnapshot {
            relay_schemas: ahash::HashMap::from_iter([(
                relay.clone(),
                test_schema(&[("value", ParseAsType::I64)]),
            )]),
            relay_services: ahash::HashMap::from_iter([(relay, former_services)]),
            ..DomainRoutingSnapshot::default()
        },
    );
    let mut routing = former_runtime
        .domain_routing_cache(&domain("default"))
        .expect("the former owner installed the domain");
    let watches = former_runtime.inner.remote_ack_watcher_tasks.len();

    let forward = spawn_forward(&runtime, &services, batch);
    let held = former.hold_next().await;
    assert!(
        held.payload.acks.iter().any(Option::is_some),
        "the batch asks its owner to watch its record"
    );
    let mut installation = FailoverInstallation::begin(&services);
    assert!(
        installation.gate.wait_quiescent().await,
        "the former owner confirms that it admitted nothing, so the delivery releases its \
         dispatch permits"
    );
    former_runtime
        .handle_remote_stream(held.payload, held.admission, &mut routing)
        .await
        .expect("a cancelled delivery is no failure of the node that received it");

    assert_eq!(
        former_runtime.inner.remote_ack_watcher_tasks.len(),
        watches,
        "the former owner watches no record of the batch"
    );
    let new_owner = installation.complete(&runtime, &services);
    timeout(HANG_GUARD, forward)
        .await
        .expect("the delivery ends once the new route is in force")
        .expect("the delivery task joins")
        .expect("the unit's new owner admits the batch");
    new_owner.stop().await;
    former.stop_with_nothing_more().await;
}

/// Publishes, as discovery does, a membership that lists `live` alone.
fn publish_membership(runtime: &Runtime, live: &[&str]) {
    let live = live
        .iter()
        .map(|name| named::<ClusterNodeName>(name))
        .collect::<std::collections::BTreeSet<_>>();
    runtime
        .inner
        .remote_dispatcher
        .load_full()
        .assured("attaching the loopback cluster attaches the dispatcher")
        .interconnect
        .replace_live_nodes(&live);
}

/// Forwards `batch` to the owner of relay `orders` from the ingest path, in its own task.
pub(super) fn spawn_forward(
    runtime: &Runtime,
    services: &Arc<RelayBoundaryServices>,
    batch: RelayRecordBatch,
) -> nervix_primitives::task::JoinHandle<RelayDispatchResult> {
    let runtime = runtime.clone();
    let services = services.clone();
    nervix_primitives::task::spawn(async move {
        runtime
            .ingest_stream_boundary_message(
                &domain("default"),
                &named("orders"),
                &services,
                &batch,
                runtime.executor(),
                OwnerEntry::Produced,
            )
            .await
    })
}

/// Membership can remove a stopped owner before this node installs the failover that replaces it,
/// so a delivery learns that its owner left while the route naming that owner is still in force.
/// Nothing of the delivery reached the owner, so it waits for the route that replaces the owner
/// instead of failing, and gives its dispatch gates back meanwhile: another change engaging them
/// finds no delivery to wait for. The batch then goes exactly once to the owner the new route
/// names, here this node.
#[nervix_primitives::test(start_paused = true)]
async fn a_delivery_whose_owner_left_waits_for_the_route_that_replaces_it_holding_no_gate() {
    let (runtime, services) = runtime_forwarding_to_a_departed_owner().await;
    publish_membership(&runtime, &["node-1"]);
    let (batch, acks, completion) = acknowledged_batch();
    let forward = spawn_forward(&runtime, &services, batch);
    sleep(Duration::from_millis(100)).await;
    assert!(
        !forward.is_finished(),
        "a delivery whose owner left before it reached that owner waits for the route that \
         replaces the owner"
    );

    let mut other_change = RelayDispatchGateLease::engage_producers(
        services.fanout.dispatch_gate(),
        Instant::now() + Duration::from_secs(30),
        "another change of the domain holds the relay's producers",
    );
    let quiescent = timeout(Duration::from_secs(1), other_change.wait_quiescent())
        .await
        .expect("the waiting delivery holds no dispatch permit for another change to wait for");
    assert!(quiescent, "the other change's gate becomes quiescent");
    drop(other_change);
    sleep(Duration::from_millis(100)).await;
    assert!(
        !forward.is_finished(),
        "a change that leaves the route in force does not end the wait"
    );

    let mut installation = FailoverInstallation::begin(&services);
    installation
        .wait_quiescent("the waiting delivery holds no dispatch permit")
        .await;
    let mut new_owner = installation.complete(&runtime, &services);

    timeout(Duration::from_secs(5), forward)
        .await
        .expect("the delivery ends once the new route is in force")
        .expect("the delivery task joins")
        .expect("the unit's new owner admits the batch");
    new_owner.assert_delivers_once(acks, completion).await;
    new_owner.stop().await;
}

/// A delivery that waits for the route that replaces an owner that left goes to that owner again
/// when membership lists it again before any route change, as a voter that returns within the
/// failover grace keeps its work. It asks for its grant there once more, and when the owner leaves
/// again it waits again, until the failover's route takes the batch to the unit's new owner exactly
/// once.
#[nervix_primitives::test(start_paused = true)]
async fn a_delivery_whose_owner_left_goes_to_that_owner_when_it_returns() {
    let (runtime, services) = runtime_forwarding_to_a_departed_owner().await;
    let domain = domain("default");
    let faults = &runtime.inner.fault_injection;
    faults.pause_relay_before_grant(domain.as_str().to_string());
    let (batch, acks, completion) = acknowledged_batch();
    let forward = spawn_forward(&runtime, &services, batch);
    timeout(
        Duration::from_secs(5),
        faults.wait_for_relay_before_grant_pause(domain.as_str()),
    )
    .await
    .expect("the delivery reaches its grant boundary");
    publish_membership(&runtime, &["node-1"]);
    faults.release_relay_before_grant_pause(domain.as_str());
    sleep(Duration::from_millis(100)).await;
    assert!(
        !forward.is_finished(),
        "the delivery waits once it finds its owner gone"
    );

    faults.pause_relay_before_grant(domain.as_str().to_string());
    publish_membership(&runtime, &["node-1", "node-2"]);
    timeout(
        Duration::from_secs(5),
        faults.wait_for_relay_before_grant_pause(domain.as_str()),
    )
    .await
    .expect("the delivery asks the returned owner for its grant on the unchanged route");

    publish_membership(&runtime, &["node-1"]);
    faults.release_relay_before_grant_pause(domain.as_str());
    sleep(Duration::from_millis(100)).await;
    assert!(
        !forward.is_finished(),
        "the delivery waits again once its owner leaves again"
    );
    let mut installation = FailoverInstallation::begin(&services);
    installation
        .wait_quiescent("the waiting delivery holds no dispatch permit")
        .await;
    let mut new_owner = installation.complete(&runtime, &services);

    timeout(Duration::from_secs(5), forward)
        .await
        .expect("the delivery ends once the new route is in force")
        .expect("the delivery task joins")
        .expect("the unit's new owner admits the batch");
    new_owner.assert_delivers_once(acks, completion).await;
    new_owner.stop().await;
}

/// Forwards `batch` to `node-2`, which does not list `node-1`, the node of `runtime`, as a member
/// yet and so holds the delivery's grant back, and then has `node-2` leave the membership of
/// `node-1` too. The delivery goes on, because no run of the owner was handed the batch.
async fn forward_to_an_owner_that_leaves_before_it_grants(
    runtime: &Runtime,
    services: &Arc<RelayBoundaryServices>,
    owner: &LiveFormerOwner,
    batch: RelayRecordBatch,
) -> nervix_primitives::task::JoinHandle<RelayDispatchResult> {
    owner
        .transport
        .replace_live_nodes(&BTreeSet::from([owner.transport.node_id().clone()]));
    let forward = spawn_forward(runtime, services, batch);
    let sending = runtime
        .inner
        .remote_dispatcher
        .load_full()
        .assured("attaching the loopback cluster attaches the dispatcher")
        .interconnect
        .clone();
    timeout(HANG_GUARD, async {
        while sending.snapshot().leased_streams[PoolClass::Relay.index()] == 0 {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the delivery asks the owner for its grant");
    sleep(Duration::from_millis(100)).await;
    publish_membership(runtime, &["node-1"]);
    sleep(Duration::from_millis(100)).await;
    assert!(
        !forward.is_finished(),
        "the delivery keeps rows that never left this node"
    );
    forward
}

/// The owner of a relay unit can leave this node's membership after it was asked for a grant and
/// before it was handed the batch. The delivery then waits as one that never reached the owner,
/// holding no dispatch gate, and the batch goes exactly once to the owner that the failover's route
/// names.
#[nervix_primitives::test]
async fn a_batch_whose_owner_left_before_it_granted_it_follows_the_route_that_replaces_it() {
    let (runtime, services, former) = runtime_forwarding_to_a_live_owner().await;
    let (batch, acks, completion) = acknowledged_batch();
    let forward =
        forward_to_an_owner_that_leaves_before_it_grants(&runtime, &services, &former, batch).await;

    let mut installation = FailoverInstallation::begin(&services);
    installation
        .wait_quiescent("the waiting delivery holds no dispatch permit")
        .await;
    let mut new_owner = installation.complete(&runtime, &services);
    timeout(HANG_GUARD, forward)
        .await
        .expect("the delivery ends once the new route is in force")
        .expect("the delivery task joins")
        .expect("the unit's new owner admits the batch");
    new_owner.assert_delivers_once(acks, completion).await;
    new_owner.stop().await;
    former.stop_with_nothing_more().await;
}

/// The owner can also come back before any route replaces it. It then gets the batch it was asked
/// to grant, exactly once, as soon as it lists this node as well.
#[nervix_primitives::test]
async fn a_batch_whose_owner_left_before_it_granted_it_goes_to_that_owner_when_it_returns() {
    let (runtime, services, owner) = runtime_forwarding_to_a_live_owner().await;
    let (batch, _acks, _completion) = acknowledged_batch();
    let forward =
        forward_to_an_owner_that_leaves_before_it_grants(&runtime, &services, &owner, batch).await;

    publish_membership(&runtime, &["node-1", "node-2"]);
    let sending = runtime
        .inner
        .remote_dispatcher
        .load_full()
        .assured("attaching the loopback cluster attaches the dispatcher")
        .interconnect
        .clone();
    connect_transports(&sending, &owner.transport);
    let mut returned = ReceiverRun {
        transport: owner.transport,
        received: owner.received,
    };
    returned.hear_from(&sending);
    returned.admit_next_batch().await;
    timeout(HANG_GUARD, forward)
        .await
        .expect("the delivery ends once its owner admitted the batch")
        .expect("the delivery task joins")
        .expect("the owner that returned admits the batch");
    assert!(
        returned.received.try_recv().is_err(),
        "the batch reaches the owner once"
    );
    returned.stop().await;
}

/// A delivery whose owner left and that no route change or return of that owner ever lets carry
/// on fails when its admission bound, `REMOTE_RELAY_TOTAL_TIMEOUT`, passes, and not before. It
/// never asks the owner it never reached to cancel it, and the failure names both the bound and
/// that owner.
#[nervix_primitives::test(start_paused = true)]
async fn a_delivery_whose_owner_left_fails_only_when_its_admission_bound_passes() {
    let (runtime, services) = runtime_forwarding_to_a_departed_owner().await;
    let bound = runtime
        .inner
        .remote_dispatcher
        .load_full()
        .assured("attaching the loopback cluster attaches the dispatcher")
        .registry
        .timing()
        .remote_relay_total_timeout;
    publish_membership(&runtime, &["node-1"]);
    let (batch, _acks, completion) = acknowledged_batch();
    let started = Instant::now();

    let after_the_bound = bound
        .checked_add(Duration::from_secs(60))
        .assured("the five-minute admission bound and a minute fit a duration");
    let unadmitted = timeout(after_the_bound, spawn_forward(&runtime, &services, batch))
        .await
        .expect("the delivery ends by its admission bound")
        .expect("the delivery task joins")
        .expect_err("no route ever replaces the owner that left");
    let waited = started.elapsed();

    assert_eq!(unadmitted.rows.batch.batch().num_rows(), 1);
    assert!(
        matches!(
            unadmitted.cause.current_context(),
            RelayRefusal::RemoteAdmission
        ),
        "{:#}",
        unadmitted.cause
    );
    assert!(
        matches!(
            unadmitted.cause.downcast_ref::<RemoteDispatchError>(),
            Some(RemoteDispatchError::AdmissionTotalTimeout { .. })
        ),
        "{:#}",
        unadmitted.cause
    );
    assert!(
        waited >= bound,
        "the delivery waited for the route that replaces its owner for its whole admission bound \
         of {bound:?}, not {waited:?}"
    );
    let AckOutcome::NoAck(reason) = completion.wait().await else {
        panic!("a delivery whose admission bound passed fails its record");
    };
    assert!(
        reason.contains("waiting for relay admission from node 'node-2'")
            && reason.contains("never reached node 'node-2'"),
        "the failure names the bound and the owner the delivery never reached: {reason}"
    );
}

/// A stopping node awaits no route that replaces an owner that left: when every node stops, none is
/// published at all, and its save would wait for it without end. A delivery that finds its owner
/// gone on a stopping node therefore fails at once, as work that reaches a peer after that peer
/// saved does, and the failure says why.
#[nervix_primitives::test(start_paused = true)]
async fn a_stopping_node_fails_a_delivery_whose_owner_left_at_once() {
    let (runtime, services) = runtime_forwarding_to_a_departed_owner().await;
    runtime.close_local_intake();
    publish_membership(&runtime, &["node-1"]);
    let (batch, _acks, completion) = acknowledged_batch();

    let unadmitted = timeout(
        Duration::from_secs(5),
        spawn_forward(&runtime, &services, batch),
    )
    .await
    .expect("a stopping node awaits no route that replaces the owner that left")
    .expect("the delivery task joins")
    .expect_err("nothing replaces the owner that left on a stopping node");

    assert_eq!(unadmitted.rows.batch.batch().num_rows(), 1);
    assert!(
        matches!(
            unadmitted.cause.current_context(),
            RelayRefusal::RemoteAdmission
        ),
        "{:#}",
        unadmitted.cause
    );
    assert!(
        matches!(
            unadmitted.cause.downcast_ref::<RemoteDispatchError>(),
            Some(RemoteDispatchError::ReceiverLeftWhileStopping { .. })
        ),
        "{:#}",
        unadmitted.cause
    );
    let AckOutcome::NoAck(reason) = completion.wait().await else {
        panic!("a delivery a stopping node gives up fails its record");
    };
    assert!(
        reason.contains("this node is stopping") && reason.contains("never reached node 'node-2'"),
        "the failure names the stop and the owner the delivery never reached: {reason}"
    );
}

/// A delivery that already waits for the route that replaces an owner that left ends as its node
/// begins stopping, instead of holding the node's stop until its admission bound passes.
#[nervix_primitives::test(start_paused = true)]
async fn a_delivery_waiting_for_its_departed_owner_fails_once_its_node_begins_stopping() {
    let (runtime, services) = runtime_forwarding_to_a_departed_owner().await;
    publish_membership(&runtime, &["node-1"]);
    let (batch, _acks, completion) = acknowledged_batch();
    let forward = spawn_forward(&runtime, &services, batch);
    sleep(Duration::from_millis(100)).await;
    assert!(
        !forward.is_finished(),
        "a serving node's delivery waits for the route that replaces the owner that left"
    );

    runtime.close_local_intake();
    let unadmitted = timeout(Duration::from_secs(5), forward)
        .await
        .expect("the wait ends as its node begins stopping")
        .expect("the delivery task joins")
        .expect_err("nothing replaces the owner that left on a stopping node");

    assert_eq!(unadmitted.rows.batch.batch().num_rows(), 1);
    assert!(
        matches!(
            unadmitted.cause.current_context(),
            RelayRefusal::RemoteAdmission
        ),
        "{:#}",
        unadmitted.cause
    );
    assert!(
        matches!(
            unadmitted.cause.downcast_ref::<RemoteDispatchError>(),
            Some(RemoteDispatchError::ReceiverLeftWhileStopping { .. })
        ),
        "{:#}",
        unadmitted.cause
    );
    let AckOutcome::NoAck(reason) = completion.wait().await else {
        panic!("a delivery a stopping node gives up fails its record");
    };
    assert!(
        reason.contains("this node is stopping") && reason.contains("never reached node 'node-2'"),
        "the failure names the stop and the owner the delivery never reached: {reason}"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_batch_held_before_its_grant_follows_the_route_that_replaces_its_departed_owner() {
    let (runtime, services) = runtime_forwarding_to_a_departed_owner().await;
    let domain = domain("default");
    let relay = named::<RelayName>("orders");
    runtime
        .inner
        .fault_injection
        .pause_relay_before_grant(domain.as_str().to_string());
    let (batch, acks, completion) = acknowledged_batch();
    let forward = nervix_primitives::task::spawn({
        let runtime = runtime.clone();
        let services = services.clone();
        let domain = domain.clone();
        async move {
            runtime
                .ingest_stream_boundary_message(
                    &domain,
                    &relay,
                    &services,
                    &batch,
                    runtime.executor(),
                    OwnerEntry::Produced,
                )
                .await
        }
    });
    timeout(
        Duration::from_secs(5),
        runtime
            .inner
            .fault_injection
            .wait_for_relay_before_grant_pause(domain.as_str()),
    )
    .await
    .expect("the delivery reaches its grant boundary holding its dispatch permits");

    let mut installation = FailoverInstallation::begin(&services);
    runtime
        .inner
        .fault_injection
        .release_relay_before_grant_pause(domain.as_str());
    installation
        .wait_quiescent(
            "the retired delivery releases its dispatch permits without contacting anyone",
        )
        .await;
    let mut new_owner = installation.complete(&runtime, &services);

    timeout(Duration::from_secs(5), forward)
        .await
        .expect("the delivery ends once the new route is in force")
        .expect("the delivery task joins")
        .expect("the unit's new owner admits the batch");
    new_owner.assert_delivers_once(acks, completion).await;
    new_owner.stop().await;
}

/// The same failover, when the route change retires the delivery's channel while the delivery
/// waits for room to store its records: it has sent nothing on that channel, so it follows the new
/// route as well, and its record succeeds through the new owner alone.
#[nervix_primitives::test(start_paused = true)]
async fn a_batch_waiting_to_store_its_records_follows_the_route_that_replaces_its_departed_owner() {
    let (runtime, services) = runtime_forwarding_to_a_departed_owner().await;
    let domain = domain("default");
    let relay = named::<RelayName>("orders");
    let local = named::<ClusterNodeName>("node-1");
    runtime
        .inner
        .fault_injection
        .fill_transfer_room_before_next_record_storage_on(local.clone());
    let (batch, acks, completion) = acknowledged_batch();
    let forward = nervix_primitives::task::spawn({
        let runtime = runtime.clone();
        let services = services.clone();
        async move {
            runtime
                .ingest_stream_boundary_message(
                    &domain,
                    &relay,
                    &services,
                    &batch,
                    runtime.executor(),
                    OwnerEntry::Produced,
                )
                .await
        }
    });
    // The delivery now holds its dispatch permits and waits for room to store its records.
    sleep(Duration::from_millis(100)).await;
    assert!(
        runtime.inner.fault_injection.room_fill_holds_on(&local),
        "the delivery reached the storage of its records"
    );
    assert!(
        !forward.is_finished(),
        "the delivery waits for room to store its records"
    );

    let mut installation = FailoverInstallation::begin(&services);
    installation
        .wait_quiescent(
            "the delivery whose channel was retired before it sent anything releases its dispatch \
             permits at once",
        )
        .await;
    runtime.inner.fault_injection.release_room_fill_on(&local);
    let mut new_owner = installation.complete(&runtime, &services);

    timeout(Duration::from_secs(5), forward)
        .await
        .expect("the delivery ends once the new route is in force")
        .expect("the delivery task joins")
        .expect("the unit's new owner admits the batch");
    new_owner.assert_delivers_once(acks, completion).await;
    new_owner.stop().await;
}
