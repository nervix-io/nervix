//! A coordinated hold engaging on the cluster node of a relay's writer and on the relay's owner
//! while the writer's batches are on their way, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that a hold engages on both cluster nodes, in the order its gate
//!   decides, while the owner admits the writer's batches one after another.
//! - **Depends on.** The production relay boundary, owner buffer and dispatch gates, the order in
//!   which a gate engages its cluster nodes, and the Shuttle runner.
//! - **Must not know.** Plexus, transactions, the interconnect or connector internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeSet, time::Duration};

use nervix_model_harness::shuttle::check_random;
use nervix_models::ClusterNodeName;
use nervix_primitives::{
    sync::{mpsc, oneshot, watch},
    time::Instant,
};

use super::*;
use crate::{registry::EntityGateEngagementOrder, runtime_ack::AckOutcome};

/// The batches the writer sends while the hold engages.
const BATCHES: usize = 3;

/// A hold engages on the cluster node of a relay's writer and on the relay's owner, one after the
/// other, while the writer's batches are on their way to that owner. The writer keeps its own
/// gate's permit for each batch until the owner admits it, as a delivery to an owner on another
/// cluster node does, and the owner admits the writer's next batch only once the one before has
/// entered the relay, as its receiving lane does. The relay's buffer holds one batch. Whatever the
/// interleaving, and whichever of the two cluster nodes comes first by name, the fence of each one
/// completes in the order the gate decides. Once the hold is released, every batch reaches the
/// relay's consumer exactly once and is acknowledged.
#[test]
fn shuttle_a_hold_engages_while_a_writer_on_another_cluster_node_sends_into_a_relay_it_closes() {
    check_random(
        || {
            shuttle::future::block_on(async {
                for (writer, owner) in [("node-3", "node-1"), ("node-1", "node-2")] {
                    nervix_primitives::task::consume_budget().await;
                    let writer = named(writer);
                    let owner = named(owner);
                    let order = engagement_order(&writer, &owner);
                    assert_eq!(
                        order,
                        [writer.clone(), owner.clone()],
                        "the writer's cluster node engages before the owner's"
                    );
                    hold_while_batches_are_on_their_way(&writer, &owner, &order).await;
                }
            });
        },
        1_000,
    );
}

/// The order in which a hold that closes `shared` engages `writer`, which hands batches of it to
/// `owner`, and `owner`.
fn engagement_order(writer: &ClusterNodeName, owner: &ClusterNodeName) -> Vec<ClusterNodeName> {
    let relay = named::<RelayName>("shared");
    EntityGateEngagementOrder::handing([(&relay, writer, owner)]).arrange(
        &BTreeSet::from([writer.clone(), owner.clone()]),
        std::slice::from_ref(&relay),
    )
}

/// The hold engages on the cluster nodes in `order`, while `writer` sends its batches to `owner`.
async fn hold_while_batches_are_on_their_way(
    writer: &ClusterNodeName,
    owner: &ClusterNodeName,
    order: &[ClusterNodeName],
) {
    let relay = named::<RelayName>("shared");
    // The gate of the relay on the writer's cluster node, which each of its deliveries takes.
    let writer_gate = Arc::new(RelayDispatchGate::default());
    // The relay on its owner's cluster node. A relay declared without CAPACITY keeps the default
    // relay buffer of one batch.
    let services = Arc::new(RelayBoundaryServices::new(
        RelayBoundaryFanout::direct_with_capacity(nervix_models::default_relay_buffer()),
        0,
        0,
        Vec::new(),
        None,
        RelayPartitioning::Whole,
        Arc::new(crate::runtime_ack::AckRootTracker::default()),
    ));
    let mut consumer = services.add_local_runtime_consumer(AckMode::Attached);
    let metrics = crate::metrics::RuntimeMetrics::default().resolve_relay_metrics(
        &domain("default"),
        &relay,
        Unit::SINGLE,
        None,
        RELAY_BUFFER_DIRECTION_CONCRETE,
        None,
    );
    let (mut owner_receiver, _owner_buffer) = services.activate_owner_buffer(Unit::SINGLE, metrics);

    // The owner takes one batch at a time from its buffer and hands it on, as its task does.
    let handing_on = services.clone();
    let (_owner_runs, orders) = watch::channel(RelayOwnerOrder::Serve);
    let owner_task = nervix_primitives::task::spawn(async move {
        for _ in 0..BATCHES {
            let mut batch = owner_receiver
                .recv()
                .await
                .assured("the owner buffer outlives the owner's loop");
            handing_on
                .fanout_owner_batch(
                    &domain("default"),
                    &named("shared"),
                    Unit::SINGLE,
                    &mut batch,
                    &ConfiguredFaultInjection::default(),
                    &orders,
                )
                .await
                .assured("the relay keeps its one attached consumer");
        }
    });
    let consuming = nervix_primitives::task::spawn(async move {
        for _ in 0..BATCHES {
            consumer
                .recv()
                .await
                .assured("each batch reaches the relay's consumer")
                .ack_success();
        }
        consumer
    });

    // The owner's receiving lane: it counts a batch as the relay's, answers its admission, puts the
    // batch into the relay as what the relay accepted, and only then takes the writer's next batch.
    let (lane, mut arrivals) = mpsc::unbounded_channel::<(RelayRecordBatch, oneshot::Sender<()>)>();
    let admitting = services.clone();
    let lane_task = nervix_primitives::task::spawn(async move {
        for _ in 0..BATCHES {
            let (batch, admitted) = arrivals
                .recv()
                .await
                .assured("the writer sends every batch");
            let entering = admitting.inject_owner_delivery(Unit::SINGLE, &batch);
            admitted
                .send(())
                .assured("the writer waits for its batch's admission");
            let entered = entering.await;
            // The writer's own share, as the route resolves it after its dispatch.
            batch.ack_success();
            assert!(
                entered.is_ok(),
                "the relay takes every batch its owner admitted"
            );
        }
    });

    // The writer takes its own gate for each batch and keeps the permit until the owner admits the
    // batch.
    let mut completions = Vec::with_capacity(BATCHES);
    let mut sent = Vec::with_capacity(BATCHES);
    for _ in 0..BATCHES {
        let (root, completion) = AckSet::root();
        completions.push(completion);
        let mut batch = quiesce_test_batch();
        batch.acks = vec![root].into();
        sent.push(batch);
    }
    let sending = writer_gate.clone();
    let writer_task = nervix_primitives::task::spawn(async move {
        for batch in sent {
            let _permit = sending.acquire_dispatch().await;
            let (admitted, admission) = oneshot::channel();
            lane.send((batch, admitted))
                .assured("the owner's lane takes every batch");
            admission
                .await
                .assured("the owner admits every batch the writer sends");
        }
    });

    // The hold engages on one cluster node after the other, as its coordinator asks them. Each
    // closes the relay's gate to producers and waits until no batch keeps a permit of it.
    let mut leases = Vec::with_capacity(order.len());
    for node in order {
        let gate = if node == owner {
            services.fanout.dispatch_gate()
        } else {
            assert_eq!(
                node, writer,
                "the hold engages the writer's and the owner's cluster nodes alone"
            );
            writer_gate.clone()
        };
        let mut lease = RelayDispatchGateLease::engage_producers(
            gate,
            Instant::now() + Duration::from_secs(86_400),
            "coordinated hold",
        );
        assert!(
            lease.wait_quiescent().await,
            "the hold engages on '{node}' while the writer's batches are on their way"
        );
        leases.push(lease);
    }
    drop(leases);

    writer_task.await.assured("the writer sends every batch");
    lane_task.await.assured("the lane admits every batch");
    owner_task.await.assured("the owner hands every batch on");
    let mut consumer = consuming.await.assured("the consumer takes every batch");
    assert!(
        matches!(consumer.try_recv(), RelayTryRecv::Empty),
        "every batch reaches the relay's consumer exactly once"
    );
    for completion in completions {
        assert_eq!(completion.wait().await, AckOutcome::Ack);
    }
}
