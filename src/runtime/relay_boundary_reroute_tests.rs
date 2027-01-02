//! Relay boundary tests for a delivery whose unit's route changes before it reaches the owner.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests that a delivery a route change retires before the owner it named
//!   admitted it follows the unit to its new owner, from the ingest path and from a relay producer,
//!   whether nothing of it reached that owner or a live one held it undecided, that one the owner
//!   admitted does not, and that a producer whose own branch ended fails such a delivery instead.
//!   Also that a delivery waits, holding up no hold, when its owner left before it got there, or
//!   gave it back because another node owns the unit by now. It goes on along the route that
//!   replaces the owner, or to that owner again once it returned or a later revision kept it, and
//!   it fails only when its admission bound passes, its node is stopping, or the node installs its
//!   next route only after work it has in hand. And which of these senders count as waiting for the
//!   relay on this node.
//! - **Depends on.** The runtime relay boundary, a loopback cluster, authenticated loopback
//!   transports between two nodes and the runtime test fixtures.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_interconnect::{RelayAdmissionDecision, TransportOptions};
use nervix_models::{AckMode, ClusterNodeName, ParseAsType, RelayName};
use nervix_primitives::{
    sync::Arc,
    time::{sleep, timeout},
};

use super::*;
use crate::{
    metrics::CountedSends,
    runtime::{
        remote_dispatch::RemoteDispatchError,
        test_fixtures::{
            attach_loopback_cluster_over,
            delivering_nodes::{DeliveringNode, HANG_GUARD, ReceivingRun},
        },
    },
    runtime_ack::{AckCompletion, AckOutcome, AckSet},
};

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
        RelayBoundaryFanout::unparametrized_with_capacity(STUPID_CHANNEL_CAPACITY_REMOVE_ME),
        &RemoteRuntimeConsumers::default(),
        Some(dispatcher),
        RelayPartitioning::Whole,
        Arc::new(crate::runtime_ack::AckRootTracker::default()),
    ));
    services.replace_owner_routes(
        &RelayOwnerRoutes::single(named::<ClusterNodeName>("node-2"))
            .at_revision(Some(FORMER_ROUTE_REVISION)),
        RouteChange::Planned,
    );
    services
}

/// This node, `node-1`, which forwards batches of its relay `orders` to the relay's owner, `node-2`.
/// That node is live. It takes in what it is sent and decides nothing about it by itself, as a node
/// that runs no graph does.
struct ForwardingNode {
    node: DeliveringNode,
    services: Arc<RelayBoundaryServices>,
    former: ReceivingRun,
}

impl ForwardingNode {
    async fn start() -> Self {
        let node = DeliveringNode::start().await;
        let former = node
            .run_of(&named("node-2"), TransportOptions::default())
            .await;
        let services = orders_owned_by_node_2(&node.runtime);
        Self {
            node,
            services,
            former,
        }
    }
}

/// How many senders of relay `orders` wait on the node of `runtime` now.
fn waiting_senders(runtime: &Runtime) -> u64 {
    runtime.waiting_relay_senders(&domain("default"), &named("orders"))
}

fn acknowledged_batch() -> (RelayRecordBatch, AckSet, AckCompletion) {
    let (acks, completion) = AckSet::root();
    let mut batch = quiesce_test_batch();
    batch.acks = vec![acks.clone()].into();
    (batch, acks, completion)
}

/// Starts `node-1` over `executor` forwarding relay `orders` to a live `node-2`.
pub(super) async fn node_forwarding_to_a_live_owner(
    executor: nervix_execution::Executor,
) -> (DeliveringNode, Arc<RelayBoundaryServices>, ReceivingRun) {
    let node = DeliveringNode::start_with(executor).await;
    let owner = node
        .run_of(&named("node-2"), TransportOptions::default())
        .await;
    let services = orders_owned_by_node_2(&node.runtime);
    (node, services, owner)
}

/// A producer of relay `orders` on this node, as a processor or reingestor holds one, whose own
/// branch ends when `lifetime` is cancelled.
pub(super) fn relay_producer(
    runtime: &Runtime,
    services: &Arc<RelayBoundaryServices>,
    lifetime: &CancellationToken,
) -> ConcreteRelayRuntime {
    ConcreteRelayRuntime::new(ConcreteRelayRuntimeBuild {
        incarnation: None,
        key: None,
        runtime: runtime.clone(),
        domain: domain("default"),
        relay: named("orders"),
        services: services.clone(),
        delivery_lifetime: lifetime.clone(),
    })
}

/// The forced recovery installation that moves the relay's unit from `node-2` to this node,
/// `node-1`, once it has begun: it holds the relay's gates, and the route that names `node-2` is
/// still in force.
pub(super) struct FailoverInstallation {
    route: RelayOwnerRoutes,
    hold: Vec<RelayDispatchGateLease>,
}

impl FailoverInstallation {
    pub(super) fn begin(services: &RelayBoundaryServices) -> Self {
        let route = RelayOwnerRoutes::single(named::<ClusterNodeName>("node-1"));
        let hold = services.fanout.engage_hold(
            None,
            RelayHold::EntriesAndArrivals,
            Instant::now() + Duration::from_secs(30),
            "forced recovery installs the unit's new route",
        );
        Self { route, hold }
    }

    /// Waits, as the installation does before it replaces what reads the relay, until every sender
    /// that passed the gates before is done.
    pub(super) async fn wait_quiescent(&mut self) {
        wait_quiescent(
            &mut self.hold,
            "a delivery on its way to a stopped owner holds up no installation",
        )
        .await;
    }

    /// Registers the relay's one attached reader on this node, then replaces the route to the owner
    /// that was lost with the one that names this node, and opens the gates.
    pub(super) fn complete(self, services: &Arc<RelayBoundaryServices>) -> NewOwner {
        let consumer = services
            .fanout
            .register_reader(&test_reader("consumer"), AckMode::Attached);
        services.replace_owner_routes(&self.route, RouteChange::Forced);
        drop(self.hold);
        NewOwner { consumer }
    }
}

/// Waits until `hold` is in force everywhere. `expectation` says why no sender keeps it waiting.
pub(super) async fn wait_quiescent(hold: &mut [RelayDispatchGateLease], expectation: &str) {
    for gate in hold {
        let fenced = timeout(Duration::from_secs(1), gate.wait_quiescent())
            .await
            .expect(expectation);
        assert!(fenced, "the hold is in force before its deadline");
    }
}

/// The unit's owner on this node once the failover installed it, seen by the relay's reader.
pub(super) struct NewOwner {
    pub(super) consumer: RelayRuntimeFanIn,
}

impl NewOwner {
    /// Asserts that the forwarded batch reaches the consumer exactly once and that its record, whose
    /// source share the test holds as `acks`, succeeds through this owner alone.
    async fn assert_delivers_once(&mut self, acks: AckSet, completion: AckCompletion) {
        acks.ack_success();
        let delivered = timeout(HANG_GUARD, self.consumer.recv())
            .await
            .expect("the new owner's relay takes the batch")
            .expect("the consumer stays registered");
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
}

/// A forced failover moves a relay unit away from a node that stopped while this node is still
/// delivering a batch to it. Installing the new route retires the delivery's channel. Nothing of
/// the delivery reached the stopped owner, so the installation does not wait on that owner, and
/// the batch goes exactly once to the owner the new route names, here this node.
#[nervix_primitives::test(start_paused = true)]
async fn a_batch_forwarded_to_a_departed_owner_follows_the_route_that_replaces_it() {
    let (runtime, services) = runtime_forwarding_to_a_departed_owner().await;
    let (batch, acks, completion) = acknowledged_batch();
    let forward = spawn_forward(&runtime, &services, batch);
    // The delivery now waits for a connection to `node-2`.
    sleep(Duration::from_millis(100)).await;
    assert!(
        !forward.is_finished(),
        "a delivery to an owner nothing routes to keeps trying within its no-progress bound"
    );

    let mut installation = FailoverInstallation::begin(&services);
    installation.wait_quiescent().await;
    let mut new_owner = installation.complete(&services);

    timeout(Duration::from_secs(5), forward)
        .await
        .expect("the delivery ends once the new route is in force")
        .expect("the delivery task joins")
        .expect("the unit's new owner admits the batch");
    new_owner.assert_delivers_once(acks, completion).await;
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
        nervix_primitives::task::spawn(
            async move { producer.dispatch_boundary(&batch, None).await },
        );
    // The delivery now waits for a connection to `node-2`.
    sleep(Duration::from_millis(100)).await;
    assert!(
        !forward.is_finished(),
        "a delivery to an owner nothing routes to keeps trying within its no-progress bound"
    );

    let mut installation = FailoverInstallation::begin(&services);
    installation.wait_quiescent().await;
    let mut new_owner = installation.complete(&services);

    timeout(Duration::from_secs(5), forward)
        .await
        .expect("the delivery ends once the new route is in force")
        .expect("the delivery task joins")
        .expect("the unit's new owner admits the batch");
    new_owner.assert_delivers_once(acks, completion).await;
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
        nervix_primitives::task::spawn(
            async move { producer.dispatch_boundary(&batch, None).await },
        );
    // The delivery now waits for a connection to `node-2`.
    sleep(Duration::from_millis(100)).await;
    assert!(
        !forward.is_finished(),
        "a delivery to an owner nothing routes to keeps trying within its no-progress bound"
    );

    let mut installation = FailoverInstallation::begin(&services);
    lifetime.cancel();
    installation.wait_quiescent().await;
    let mut new_owner = installation.complete(&services);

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
}

/// A change can move a relay unit away from an owner that is live, as it moves the work of a node
/// that runs no graph. That owner holds the batch it was sent and never admits it. Installing the
/// new route ends the delivery, the former owner confirms that it admitted nothing, and the batch
/// goes exactly once to the owner the new route names, here this node. The delivery named the
/// revision that installed the route it had followed.
#[nervix_primitives::test]
async fn a_batch_a_live_owner_never_admitted_follows_the_route_that_replaces_it() {
    let ForwardingNode {
        node,
        services,
        mut former,
    } = ForwardingNode::start().await;
    let (batch, acks, completion) = acknowledged_batch();
    let forward = spawn_forward(&node.runtime, &services, batch);
    let held = former.take_next().await;
    assert_eq!(
        held.payload.route,
        RelayPayloadRoute::Ingress {
            installed_by: Some(FORMER_ROUTE_REVISION),
        }
    );

    let mut installation = FailoverInstallation::begin(&services);
    installation.wait_quiescent().await;
    let mut new_owner = installation.complete(&services);

    timeout(HANG_GUARD, forward)
        .await
        .expect("the former owner confirms that it admitted nothing, so the delivery ends")
        .expect("the delivery task joins")
        .expect("the unit's new owner admits the batch");
    assert_eq!(held.decide(), RelayAdmissionDecision::Cancelled);
    new_owner.assert_delivers_once(acks, completion).await;
    former.stop_with_nothing_more().await;
}

/// The former owner can have admitted the batch when the new route ends its delivery, with its
/// outcome still on the way. It then answers the cancellation with that admission, and the batch
/// goes to no second owner.
#[nervix_primitives::test]
async fn a_batch_a_live_owner_admitted_does_not_follow_the_route_that_replaces_it() {
    let ForwardingNode {
        node,
        services,
        mut former,
    } = ForwardingNode::start().await;
    let (batch, _acks, _completion) = acknowledged_batch();
    let forward = spawn_forward(&node.runtime, &services, batch);
    let held = former.take_next().await;
    assert_eq!(held.decide(), RelayAdmissionDecision::Admitted);

    let mut installation = FailoverInstallation::begin(&services);
    installation.wait_quiescent().await;
    let mut new_owner = installation.complete(&services);

    timeout(HANG_GUARD, forward)
        .await
        .expect("the delivery ends with the former owner's answer")
        .expect("the delivery task joins")
        .expect("the former owner admitted the batch");
    new_owner
        .assert_receives_nothing_more("a batch one owner admitted reaches no second owner")
        .await;
    former.stop_with_nothing_more().await;
}

/// A producer whose own branch ends while a live owner holds its batch undecided fails the batch's
/// rows for their source to retry, as it does when nothing of the batch reached an owner.
#[nervix_primitives::test]
async fn a_producer_that_ends_fails_the_rows_a_live_owner_never_admitted() {
    let ForwardingNode {
        node,
        services,
        mut former,
    } = ForwardingNode::start().await;
    let lifetime = CancellationToken::new();
    let mut producer = relay_producer(&node.runtime, &services, &lifetime);
    let (batch, _acks, completion) = acknowledged_batch();
    let forward =
        nervix_primitives::task::spawn(
            async move { producer.dispatch_boundary(&batch, None).await },
        );
    let held = former.take_next().await;

    let mut installation = FailoverInstallation::begin(&services);
    lifetime.cancel();
    installation.wait_quiescent().await;
    let mut new_owner = installation.complete(&services);

    let unadmitted = timeout(HANG_GUARD, forward)
        .await
        .expect("the delivery ends with its producer")
        .expect("the delivery task joins")
        .expect_err("a producer whose branch ended fails its rows");
    assert_eq!(held.decide(), RelayAdmissionDecision::Cancelled);
    assert_eq!(unadmitted.rows.batch.batch().num_rows(), 1);
    assert!(
        matches!(completion.wait().await, AckOutcome::NoAck(_)),
        "the record fails for its source to retry"
    );
    new_owner
        .assert_receives_nothing_more("the new owner never receives rows of a producer that ended")
        .await;
    former.stop_with_nothing_more().await;
}

/// An owner that decodes a batch only after its delivery was cancelled answers for none of the
/// batch's records: it starts no watch of them. The batch has gone to another owner by then, and a
/// watch here would fail records that owner took in.
#[nervix_primitives::test]
async fn an_owner_watches_no_record_of_a_batch_it_never_admitted() {
    let ForwardingNode {
        node,
        services,
        mut former,
    } = ForwardingNode::start().await;
    let former_runtime = Runtime::default();
    attach_loopback_cluster_over(&former_runtime, &named("node-2"), former.transport.clone()).await;
    let relay = named::<RelayName>("orders");
    let former_services = orders_owned_by_node_2(&former_runtime);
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
    let watches = former_runtime.inner.remote_ack_watcher_tasks.len();

    let (batch, _acks, _completion) = acknowledged_batch();
    let forward = spawn_forward(&node.runtime, &services, batch);
    let held = former.take_next().await;
    assert!(
        held.payload.acks.iter().any(Option::is_some),
        "the batch asks its owner to watch its record"
    );
    let mut installation = FailoverInstallation::begin(&services);
    installation.wait_quiescent().await;
    let _new_owner = installation.complete(&services);
    timeout(HANG_GUARD, forward)
        .await
        .expect("the former owner confirms that it admitted nothing, so the delivery ends")
        .expect("the delivery task joins")
        .expect("the unit's new owner admits the batch");

    held.hand_to(&former_runtime)
        .await
        .expect("a cancelled delivery is no failure of the node that received it");

    assert_eq!(
        former_runtime.inner.remote_ack_watcher_tasks.len(),
        watches,
        "the former owner watches no record of the batch"
    );
    former.stop_with_nothing_more().await;
}

/// A node that already installed the next graph no longer owns the relay's unit and gives a batch
/// that comes along the former route back at once. Nothing of the batch stays there. The batch waits
/// here for the route this node installs next, holds no gate open meanwhile, and goes exactly once
/// to the owner that route names, here this node.
#[nervix_primitives::test]
async fn a_batch_its_owner_gave_back_waits_for_the_next_route_holding_no_gate() {
    let ForwardingNode {
        node,
        services,
        mut former,
    } = ForwardingNode::start().await;
    let (batch, acks, completion) = acknowledged_batch();
    let forward = spawn_forward(&node.runtime, &services, batch);
    let taken = former.take_next().await;
    former.give_back(taken).await;

    let mut other_change = services.fanout.engage_hold(
        None,
        RelayHold::Entries,
        Instant::now() + Duration::from_secs(30),
        "another change of the domain holds what enters the relay",
    );
    wait_quiescent(
        &mut other_change,
        "the waiting batch holds no gate open for another change to wait for",
    )
    .await;
    drop(other_change);
    sleep(Duration::from_millis(200)).await;
    assert!(
        !forward.is_finished(),
        "a batch its owner gave back waits for the next route of this node"
    );
    assert_eq!(waiting_senders(&node.runtime), 1);

    let mut installation = FailoverInstallation::begin(&services);
    installation.wait_quiescent().await;
    let mut new_owner = installation.complete(&services);

    timeout(HANG_GUARD, forward)
        .await
        .expect("the batch goes on once the next route is in force")
        .expect("the delivery task joins")
        .expect("the unit's new owner admits the batch");
    assert_eq!(waiting_senders(&node.runtime), 0);
    new_owner.assert_delivers_once(acks, completion).await;
    former.stop_with_nothing_more().await;
}

/// The batches of one branch go to their owner one after another. While the owner has not decided
/// about the first, its sender waits for the owner's answer and the sender behind it waits for its
/// turn, so one sender waits for the relay on this node. A hold of the relay keeps the next one
/// waiting just as well.
#[nervix_primitives::test]
async fn a_sender_behind_another_delivery_or_a_hold_waits_on_its_own_node() {
    let ForwardingNode {
        node,
        services,
        mut former,
    } = ForwardingNode::start().await;
    let runtime = &node.runtime;
    let send = || {
        let (batch, _acks, _completion) = acknowledged_batch();
        spawn_forward(runtime, &services, batch)
    };
    let wait_until_waiting = async |senders: u64| {
        timeout(HANG_GUARD, async {
            while waiting_senders(runtime) != senders {
                nervix_primitives::task::consume_budget().await;
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the senders of this node are counted");
    };
    let first = send();
    let undecided = former.take_next().await;
    assert_eq!(waiting_senders(runtime), 0);
    let second = send();
    wait_until_waiting(1).await;

    let mut hold = services.fanout.engage_hold(
        None,
        RelayHold::Entries,
        Instant::now() + Duration::from_secs(30),
        "a change of the domain holds what enters the relay",
    );
    wait_quiescent(&mut hold, "a batch on its way to its owner holds no gate").await;
    former.admit(undecided).await;
    let sent = timeout(HANG_GUARD, first).await;
    sent.expect("the owner answered")
        .expect("the delivery task joins")
        .expect("the owner admits the first batch");
    sleep(Duration::from_millis(200)).await;
    assert_eq!(
        waiting_senders(runtime),
        1,
        "the second sender has its turn and waits at the gate"
    );

    drop(hold);
    former.admit_next().await;
    let sent = timeout(HANG_GUARD, second).await;
    sent.expect("the owner answered")
        .expect("the delivery task joins")
        .expect("the owner admits the second batch");
    assert_eq!(waiting_senders(runtime), 0);
    former.stop_with_nothing_more().await;
}

/// A delivery can set out along a route at the moment another one replaces it. Its channel ended
/// before it asked for a turn, so its sender waited for nothing, and the batch goes the new way.
#[nervix_primitives::test]
async fn a_delivery_that_sets_out_as_its_route_ends_counts_no_waiting_sender() {
    let ForwardingNode {
        node,
        services,
        former,
    } = ForwardingNode::start().await;
    let (batch, _acks, _completion) = acknowledged_batch();
    let part = services
        .bind_part(&batch.key, None)
        .expect("the relay's one unit is installed here");
    let unit = part.part().unit();
    let replaced = unit.owner_route();
    let mut installation = FailoverInstallation::begin(&services);
    installation.wait_quiescent().await;
    let _new_owner = installation.complete(&services);

    let (domain, relay) = (domain("default"), named("orders"));
    let delivery = services
        .deliver_to_owner(
            Sending {
                runtime: &node.runtime,
                domain: &domain,
                relay: &relay,
                part: part.part(),
                batch: &batch,
                executor: node.runtime.executor(),
                producer: None,
                departure: None,
            },
            &replaced,
        )
        .await;

    assert!(matches!(delivery, OwnerDelivery::Rerouted(_)));
    let waits = node.runtime.relay_unit_waits(&domain, &relay, unit);
    assert_eq!(waits.counted(), CountedSends::default());
    former.stop_with_nothing_more().await;
}

/// This node can skip the graph under which the owner gave a batch back, and go on to one that keeps
/// the owner its route names. The batch then goes to that owner again and names the later revision,
/// so an owner that is still on its way there holds the batch instead of giving it back.
#[rstest::rstest]
#[case::which_installs_the_route_again(true)]
#[case::which_leaves_the_domain_as_it_is(false)]
#[nervix_primitives::test]
async fn a_batch_given_back_goes_to_its_owner_again_under_a_later_revision(
    #[case] installs_routes: bool,
) {
    const LATER_REVISION: u64 = FORMER_ROUTE_REVISION + 2;

    let ForwardingNode {
        node,
        services,
        mut former,
    } = ForwardingNode::start().await;
    let (batch, acks, completion) = acknowledged_batch();
    let forward = spawn_forward(&node.runtime, &services, batch);
    let taken = former.take_next().await;
    former.give_back(taken).await;

    if installs_routes {
        services.replace_owner_routes(
            &RelayOwnerRoutes::single(named::<ClusterNodeName>("node-2"))
                .at_revision(Some(LATER_REVISION)),
            RouteChange::Planned,
        );
    } else {
        node.runtime
            .record_applied_runtime_revision(LATER_REVISION, []);
    }

    let admitted = former.admit_next().await;
    assert_eq!(
        admitted.route,
        RelayPayloadRoute::Ingress {
            installed_by: Some(LATER_REVISION),
        }
    );
    timeout(HANG_GUARD, forward)
        .await
        .expect("the delivery ends with the owner's answer")
        .expect("the delivery task joins")
        .expect("the owner admits the batch");
    let record = admitted
        .acks
        .first()
        .and_then(Option::as_ref)
        .expect("the batch asks its owner to watch its record");
    node.runtime
        .handle_remote_ack_resolution(record.resolution(RemoteAckOutcome::Ack));
    acks.ack_success();
    assert_eq!(
        timeout(HANG_GUARD, completion.wait())
            .await
            .expect("the record's acknowledgement completes"),
        AckOutcome::Ack,
        "the delivery that was given back left nothing of the record open"
    );
    former.stop_with_nothing_more().await;
}

/// A stopping node installs no further route, so a batch its owner gives back fails there at once,
/// and the failure says why.
#[nervix_primitives::test]
async fn a_stopping_node_fails_a_batch_its_owner_gives_back_at_once() {
    let ForwardingNode {
        node,
        services,
        mut former,
    } = ForwardingNode::start().await;
    let (batch, _acks, completion) = acknowledged_batch();
    let forward = spawn_forward(&node.runtime, &services, batch);
    let taken = former.take_next().await;
    node.runtime.close_local_intake();
    former.give_back(taken).await;

    let unadmitted = timeout(HANG_GUARD, forward)
        .await
        .expect("a stopping node awaits no further route")
        .expect("the delivery task joins")
        .expect_err("nothing replaces the route on a stopping node");

    assert_eq!(unadmitted.rows.batch.batch().num_rows(), 1);
    assert!(
        matches!(
            unadmitted.cause.downcast_ref::<RemoteDispatchError>(),
            Some(RemoteDispatchError::ReceiverLeftWhileStopping { .. })
        ),
        "{:#}",
        unadmitted.cause
    );
    let AckOutcome::NoAck(reason) = completion.wait().await else {
        panic!("a batch a stopping node gives up fails its record");
    };
    assert!(
        reason.contains("this node is stopping")
            && reason.contains("another node owns its relay unit by now"),
        "the failure names the stop and why the owner took nothing: {reason}"
    );
    former.stop_with_nothing_more().await;
}

/// An installation ends the parts it replaces before it installs the next routes. While this node
/// waits for such a part to finish its work, a batch that was given back awaits no route and fails at
/// once, whichever of the two came first, and the failure says why. What this node waits for in
/// another domain does not concern the batch.
#[rstest::rstest]
#[case::which_it_does_already(true)]
#[case::which_begins_later(false)]
#[nervix_primitives::test]
async fn a_batch_given_back_fails_while_an_installation_waits_for_work_in_hand(
    #[case] waits_already: bool,
) {
    let ForwardingNode {
        node,
        services,
        mut former,
    } = ForwardingNode::start().await;
    let _elsewhere = node.runtime.wait_for_busy_end(&domain("other"));
    let mut waiting = None;
    if waits_already {
        waiting = Some(node.runtime.wait_for_busy_end(&domain("default")));
    }
    let (batch, _acks, completion) = acknowledged_batch();
    let forward = spawn_forward(&node.runtime, &services, batch);
    let taken = former.take_next().await;
    former.give_back(taken).await;
    if waiting.is_none() {
        sleep(Duration::from_millis(200)).await;
        assert!(
            !forward.is_finished(),
            "the batch waits for its route while the node waits for work of another domain alone"
        );
        waiting = Some(node.runtime.wait_for_busy_end(&domain("default")));
    }

    let unadmitted = timeout(HANG_GUARD, forward)
        .await
        .expect("a batch that stands in the way of its own route awaits none")
        .expect("the delivery task joins")
        .expect_err("nothing replaces the route while the installation waits");
    drop(waiting);

    assert_eq!(unadmitted.rows.batch.batch().num_rows(), 1);
    assert!(
        matches!(
            unadmitted.cause.downcast_ref::<RemoteDispatchError>(),
            Some(RemoteDispatchError::NoRouteBeforeWorkEnds { .. })
        ),
        "{:#}",
        unadmitted.cause
    );
    let AckOutcome::NoAck(reason) = completion.wait().await else {
        panic!("a batch that awaits no route fails its record");
    };
    assert!(
        reason.contains("while an installation waits for work in hand")
            && reason.contains("another node owns its relay unit by now"),
        "the failure names the installation and why the owner took nothing: {reason}"
    );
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
            .ingest_stream_boundary_message(&domain("default"), &named("orders"), &services, &batch)
            .await
    })
}

/// Membership can remove a stopped owner before this node installs the failover that replaces it,
/// so a delivery learns that its owner left while the route naming that owner is still in force.
/// Nothing of the delivery reached the owner, so it waits for the route that replaces the owner
/// instead of failing, and holds no gate open meanwhile: another change that closes them finds no
/// delivery to wait for. The batch then goes exactly once to the owner the new route names, here
/// this node.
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

    let mut other_change = services.fanout.engage_hold(
        None,
        RelayHold::Entries,
        Instant::now() + Duration::from_secs(30),
        "another change of the domain holds what enters the relay",
    );
    wait_quiescent(
        &mut other_change,
        "the waiting delivery holds no gate open for another change to wait for",
    )
    .await;
    drop(other_change);
    sleep(Duration::from_millis(100)).await;
    assert!(
        !forward.is_finished(),
        "a change that leaves the route in force does not end the wait"
    );
    assert_eq!(waiting_senders(&runtime), 1);

    let mut installation = FailoverInstallation::begin(&services);
    installation.wait_quiescent().await;
    let mut new_owner = installation.complete(&services);

    timeout(Duration::from_secs(5), forward)
        .await
        .expect("the delivery ends once the new route is in force")
        .expect("the delivery task joins")
        .expect("the unit's new owner admits the batch");
    new_owner.assert_delivers_once(acks, completion).await;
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
    installation.wait_quiescent().await;
    let mut new_owner = installation.complete(&services);

    timeout(Duration::from_secs(5), forward)
        .await
        .expect("the delivery ends once the new route is in force")
        .expect("the delivery task joins")
        .expect("the unit's new owner admits the batch");
    new_owner.assert_delivers_once(acks, completion).await;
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
    runtime
        .inner
        .fault_injection
        .pause_relay_before_grant(domain.as_str().to_string());
    let (batch, acks, completion) = acknowledged_batch();
    let forward = spawn_forward(&runtime, &services, batch);
    timeout(
        Duration::from_secs(5),
        runtime
            .inner
            .fault_injection
            .wait_for_relay_before_grant_pause(domain.as_str()),
    )
    .await
    .expect("the delivery reaches its grant boundary");

    let mut installation = FailoverInstallation::begin(&services);
    runtime
        .inner
        .fault_injection
        .release_relay_before_grant_pause(domain.as_str());
    installation.wait_quiescent().await;
    let mut new_owner = installation.complete(&services);

    timeout(Duration::from_secs(5), forward)
        .await
        .expect("the delivery ends once the new route is in force")
        .expect("the delivery task joins")
        .expect("the unit's new owner admits the batch");
    new_owner.assert_delivers_once(acks, completion).await;
}

/// The same failover, when the route change retires the delivery's channel while the delivery
/// waits for room to store its records: it has sent nothing on that channel, so it follows the new
/// route as well, and its record succeeds through the new owner alone.
#[nervix_primitives::test(start_paused = true)]
async fn a_batch_waiting_to_store_its_records_follows_the_route_that_replaces_its_departed_owner() {
    let (runtime, services) = runtime_forwarding_to_a_departed_owner().await;
    let local = named::<ClusterNodeName>("node-1");
    // This node still knows where the stopped owner listened, so the delivery gets its turn there
    // and goes on to the memory its ask takes.
    let interconnect = &services
        .remote_dispatcher
        .as_ref()
        .assured("the fixture gives its relay a dispatcher")
        .interconnect;
    let nothing_listens = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
        .await
        .and_then(|listener| listener.local_addr())
        .expect("loopback has a free port");
    interconnect.register_outbound_target(named("node-2"), nothing_listens.into());
    runtime
        .inner
        .fault_injection
        .fill_transfer_room_before_next_record_storage_on(local.clone());
    let (batch, acks, completion) = acknowledged_batch();
    let forward = spawn_forward(&runtime, &services, batch);
    // The delivery now waits for room to store its records.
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
    installation.wait_quiescent().await;
    runtime.inner.fault_injection.release_room_fill_on(&local);
    let mut new_owner = installation.complete(&services);

    timeout(Duration::from_secs(5), forward)
        .await
        .expect("the delivery ends once the new route is in force")
        .expect("the delivery task joins")
        .expect("the unit's new owner admits the batch");
    new_owner.assert_delivers_once(acks, completion).await;
}
