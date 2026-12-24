//! Native relay-channel incarnation and routing-fence regressions.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** Exact channel retirement, idle rotation and routing-fence regression cases.
//! - **Depends on.** The production relay boundary and its shared test helpers.
//! - **Must not know.** Connector drivers, guest state or application transactions.

use super::*;

#[nervix_primitives::test]
async fn relay_drop_counts_the_copy_a_consumer_leaves_in_the_queue() {
    let services = test_relay_boundary_services();
    let mut attached = services.add_local_runtime_consumer(AckMode::Attached);
    let mut detached = services.add_local_runtime_consumer(AckMode::Detached);
    let mut batch = quiesce_test_batch();
    let hold = RelayHeldMessages::admit_local(
        services.fanout.held_messages(),
        batch.message_count(),
        batch.held_bytes(),
    )
    .expect("the relay is active");
    let expected = hold
        .first()
        .span(batch.message_count())
        .expect("the batch range fits");
    batch.relay_hold = Some(hold);
    services
        .dispatch_local_runtime_consumers(Unit::SINGLE, &batch)
        .await
        .expect("both runtime consumers have room");
    batch.ack_success();
    drop(batch);

    let taken = attached
        .recv()
        .await
        .expect("the attached consumer takes its copy");
    taken.ack_success();
    assert!(taken.relay_hold.is_none(), "a consumer owns what it took");
    services.fanout.held_messages().capture_departures();
    let discarded = detached.depart_releasing();
    assert_eq!(discarded.len(), 1);
    assert!(discarded[0].relay_hold.is_none());
    assert_eq!(services.fanout.held_messages().discard(), [expected]);
}

#[rstest::rstest]
#[case(false)]
#[case(true)]
fn forced_routing_fence_ends_changed_channels_until_publication(#[case] move_owner: bool) {
    let owner = named::<ClusterNodeName>("node-1");
    let consumers = vec![RemoteRuntimeConsumer {
        node_id: named("node-3"),
        relay: named("events"),
        mode: Some(AckMode::Attached),
        unit_modes: BTreeMap::new(),
    }];
    let services = RelayBoundaryServices::new(
        RelayBoundaryFanout::direct_with_capacity(NonZeroUsize::MIN),
        0,
        0,
        consumers.clone(),
        None,
        RelayPartitioning::Whole,
        Arc::new(crate::runtime_ack::AckRootTracker::default()),
    );
    services.replace_owner_routes(RelayOwnerRoutes::single(owner.clone()));
    let retained = services.ingress_slot(&None, Unit::SINGLE);
    let leaving = BTreeSet::new();
    services.fence_routing_change(
        &RelayOwnerRoutes::single(owner.clone()),
        &consumers,
        &leaving,
    );
    assert!(!retained.cancellation().is_cancelled());

    let destination = if move_owner { named("node-2") } else { owner };
    let destinations = if move_owner { consumers } else { Vec::new() };
    services.fence_routing_change(
        &RelayOwnerRoutes::single(destination.clone()),
        &destinations,
        &leaving,
    );
    assert!(retained.cancellation().is_cancelled());
    assert!(single_ingress_cancelled(&services, &None));
    let appearing = string_branch_key("tenant", "beta");
    assert!(single_ingress_cancelled(&services, &appearing));

    services.replace_owner_routes(RelayOwnerRoutes::single(destination));
    services.replace_remote_runtime_consumers(destinations);
    assert!(!single_ingress_cancelled(&services, &None));
    assert!(!single_ingress_cancelled(&services, &appearing));
    assert!(retained.cancellation().is_cancelled());
}

/// A committed revision that leaves a relay's owner where it is still becomes the one the relay's
/// route names, so a delivery never names an older revision than its sender installed. The channel
/// to the owner that stays keeps its lifetime.
#[test]
fn a_revision_that_keeps_an_owner_is_the_one_its_route_names() {
    let owner = named::<ClusterNodeName>("node-2");
    let services = test_relay_boundary_services();
    services.replace_owner_routes(RelayOwnerRoutes::single(owner.clone()).at_revision(Some(4)));
    let channel = services.ingress_slot(&None, Unit::SINGLE);

    services.replace_owner_routes(RelayOwnerRoutes::single(owner.clone()).at_revision(Some(5)));

    assert_eq!(
        services.owner_of(Unit::SINGLE),
        Some(RelayUnitOwner {
            node: owner,
            installed_by: Some(5),
        })
    );
    assert!(!channel.cancellation().is_cancelled());
}

#[test]
fn a_forced_fence_withdraws_only_the_consumer_route_it_removes() {
    use futures_util::FutureExt as _;

    let consumer = |node: &str, mode: AckMode| RemoteRuntimeConsumer {
        node_id: named(node),
        relay: named("events"),
        mode: Some(mode),
        unit_modes: BTreeMap::new(),
    };
    let installed = vec![
        consumer("node-2", AckMode::Attached),
        consumer("node-3", AckMode::Attached),
    ];
    let services = RelayBoundaryServices::new(
        RelayBoundaryFanout::direct_with_capacity(NonZeroUsize::MIN),
        0,
        0,
        installed,
        None,
        RelayPartitioning::Whole,
        Arc::new(crate::runtime_ack::AckRootTracker::default()),
    );
    let owners = RelayOwnerRoutes::single(named("node-1"));
    services.replace_owner_routes(owners.clone());
    let ingress = services.ingress_slot(&None, Unit::SINGLE);
    let channel = |node: &str| {
        services.outbound_slot(
            &named(node),
            &named("events"),
            RelayPayloadKind::Routed,
            &None,
            Unit::SINGLE,
        )
    };
    let removed = channel("node-2");
    let staying = channel("node-3");
    let destinations = vec![consumer("node-3", AckMode::Detached)];

    services.fence_routing_change(&owners, &destinations, &BTreeSet::new());

    assert!(removed.cancellation().is_cancelled());
    assert!(staying.cancellation().is_cancelled());
    assert!(removed.route_withdrawn().now_or_never().is_some());
    assert!(staying.route_withdrawn().now_or_never().is_none());
    assert!(ingress.route_withdrawn().now_or_never().is_none());

    services.replace_remote_runtime_consumers(destinations);
    let successor = channel("node-3");
    assert!(!successor.cancellation().is_cancelled());
    assert!(successor.route_withdrawn().now_or_never().is_none());
}

/// A unit whose owner leaves this node keeps its routes through the fence, although the change
/// moves the unit and takes one of its consumers away: that owner hands on what it holds along them
/// before the swap ends it. Its consumers are withdrawn from it, also one the next owner goes on
/// serving.
#[test]
fn a_forced_fence_keeps_the_routes_of_an_owner_that_leaves_this_node() {
    use futures_util::FutureExt as _;

    let consumer = |node: &str| RemoteRuntimeConsumer {
        node_id: named(node),
        relay: named("events"),
        mode: Some(AckMode::Attached),
        unit_modes: BTreeMap::new(),
    };
    let services = RelayBoundaryServices::new(
        RelayBoundaryFanout::direct_with_capacity(NonZeroUsize::MIN),
        0,
        0,
        vec![consumer("node-2"), consumer("node-3")],
        None,
        RelayPartitioning::Whole,
        Arc::new(crate::runtime_ack::AckRootTracker::default()),
    );
    services.replace_owner_routes(RelayOwnerRoutes::single(named("node-1")));
    let channel = |node: &str| {
        services.outbound_slot(
            &named(node),
            &named("events"),
            RelayPayloadKind::Routed,
            &None,
            Unit::SINGLE,
        )
    };
    let receivers = [channel("node-2"), channel("node-3")];
    let next_owner = RelayOwnerRoutes::single(named("node-2"));
    let next_consumers = vec![consumer("node-3")];
    let leaving = BTreeSet::from([Unit::SINGLE]);

    // The swap tells the owner that it leaves before it stops anything, and fences the relay later.
    services.withdraw_receivers_of(&leaving);
    services.fence_routing_change(&next_owner, &next_consumers, &leaving);

    for receiver in &receivers {
        assert!(!receiver.cancellation().is_cancelled());
        assert!(receiver.route_withdrawn().now_or_never().is_some());
    }
    assert!(!single_ingress_cancelled(&services, &None));

    services.replace_owner_routes(next_owner);
    services.replace_remote_runtime_consumers(next_consumers);
    for receiver in &receivers {
        assert!(receiver.cancellation().is_cancelled());
    }
    let successor = channel("node-3");
    assert!(!successor.cancellation().is_cancelled());
    assert!(successor.route_withdrawn().now_or_never().is_none());
}

/// A drop withdraws the destinations it destroyed without a new routing generation, so the
/// channels of what stays keep their lifetime. Only a withdrawal is installed: a destination it
/// would add, or one it would make attached, waits for the schedule application that fences it.
#[test]
fn a_drop_withdraws_destinations_without_ending_the_channels_that_stay() {
    let attached = |node: &str| RemoteRuntimeConsumer {
        node_id: named(node),
        relay: named("events"),
        mode: Some(AckMode::Attached),
        unit_modes: BTreeMap::new(),
    };
    let detached = |node: &str| RemoteRuntimeConsumer {
        mode: Some(AckMode::Detached),
        ..attached(node)
    };
    let installed = vec![attached("node-2"), attached("node-3"), detached("node-4")];
    let services = RelayBoundaryServices::new(
        RelayBoundaryFanout::direct_with_capacity(NonZeroUsize::MIN),
        0,
        0,
        installed.clone(),
        None,
        RelayPartitioning::Whole,
        Arc::new(crate::runtime_ack::AckRootTracker::default()),
    );
    services.replace_owner_routes(RelayOwnerRoutes::single(named("node-1")));
    let ingress = services.ingress_slot(&None, Unit::SINGLE);
    let staying = services.outbound_slot(
        &named("node-2"),
        &named("events"),
        RelayPayloadKind::Routed,
        &None,
        Unit::SINGLE,
    );

    services.withdraw_dropped_remote_runtime_consumers(vec![
        attached("node-2"),
        attached("node-3"),
        detached("node-4"),
        attached("node-5"),
    ]);
    assert_eq!(*services.remote_runtime_consumers.load_full(), installed);
    services
        .withdraw_dropped_remote_runtime_consumers(vec![attached("node-2"), attached("node-4")]);
    assert_eq!(*services.remote_runtime_consumers.load_full(), installed);

    let remaining = vec![detached("node-2"), detached("node-4")];
    services.withdraw_dropped_remote_runtime_consumers(remaining.clone());
    assert_eq!(*services.remote_runtime_consumers.load_full(), remaining);
    assert!(!ingress.cancellation().is_cancelled());
    assert!(!staying.cancellation().is_cancelled());
}

#[test]
fn idle_relay_channel_reopens_with_a_fresh_incarnation() {
    let rotation = default_idle_rotation();
    let slot = RelayOutboundSlot::new();
    let start = Instant::now();
    let first = slot.next_delivery_at(start);
    let active_at = start
        .checked_add(
            rotation
                .checked_sub(Duration::from_nanos(1))
                .expect("the relay idle duration is longer than one nanosecond"),
        )
        .expect("the default relay idle duration should fit the monotonic clock");
    let second = slot.next_delivery_at(active_at);
    let reopened = slot.next_delivery_at(
        active_at
            .checked_add(rotation)
            .expect("the default relay idle duration should fit the monotonic clock"),
    );

    assert_eq!(first.channel_incarnation, second.channel_incarnation);
    assert_eq!(first.sequence, 0);
    assert_eq!(second.sequence, 1);
    assert_ne!(first.channel_incarnation, reopened.channel_incarnation);
    assert_eq!(reopened.sequence, 0);
}

/// A receiver may forget a channel opened after this one and refuse every unseen channel at or
/// below it, so a channel that opened and carried nothing for the idle rotation opens a fresh
/// incarnation for its first batch.
#[test]
fn a_channel_left_unused_since_it_opened_reopens_before_its_first_delivery() {
    let rotation = default_idle_rotation();
    let slot = RelayOutboundSlot::new();
    let after_opening = Instant::now();
    let opened_later = uuid::Uuid::now_v7().into_bytes();

    let first = slot.next_delivery_at(
        after_opening
            .checked_add(rotation)
            .expect("the default relay idle duration should fit the monotonic clock"),
    );

    assert!(
        first.channel_incarnation > opened_later,
        "the first delivery used the incarnation the slot opened {rotation:?} before it"
    );
    assert_eq!(first.sequence, 0);
}

#[test]
fn a_channel_left_unused_since_it_reopened_reopens_before_its_next_delivery() {
    let rotation = default_idle_rotation();
    let slot = RelayOutboundSlot::new();
    let unresolved = slot.next_delivery();
    slot.reopen_delivery_channel();
    let after_reopening = Instant::now();
    let reopened_later = uuid::Uuid::now_v7().into_bytes();

    let next = slot.next_delivery_at(
        after_reopening
            .checked_add(rotation)
            .expect("the default relay idle duration should fit the monotonic clock"),
    );

    assert!(unresolved.channel_incarnation < reopened_later);
    assert!(
        next.channel_incarnation > reopened_later,
        "the next delivery used the incarnation reopened {rotation:?} before it"
    );
    assert_eq!(next.sequence, 0);
}

#[test]
fn a_channel_used_within_the_idle_rotation_of_its_opening_keeps_its_incarnation() {
    let slot = RelayOutboundSlot::new();
    let opened_later = uuid::Uuid::now_v7().into_bytes();
    let after_opening = Instant::now();

    let first = slot.next_delivery_at(after_opening);

    assert!(first.channel_incarnation < opened_later);
    assert_eq!(first.sequence, 0);
}

/// A receiver refuses a channel at or below the greatest one it forgot, so every channel this
/// process opens, at a slot's creation and at each reopening, sorts after every channel it opened
/// before.
#[test]
fn every_channel_this_process_opens_sorts_after_the_channels_it_opened_before() {
    let slots = [RelayOutboundSlot::new(), RelayOutboundSlot::new()];
    let mut previous = slots[0].next_delivery().channel_incarnation;
    let mut latest = slots[1].next_delivery().channel_incarnation;
    assert!(latest > previous);
    for round in 0..1_000 {
        previous = latest;
        let slot = &slots[round % 2];
        slot.reopen_delivery_channel();
        latest = slot.next_delivery().channel_incarnation;
        assert!(
            latest > previous,
            "reopening {round} opened {latest:?} after {previous:?}"
        );
    }
}

#[test]
fn indeterminate_delivery_reopens_with_a_fresh_channel_incarnation() {
    let slot = RelayOutboundSlot::new();
    let unresolved = slot.next_delivery();

    slot.reopen_delivery_channel();

    let retry = slot.next_delivery();
    assert_ne!(unresolved.channel_incarnation, retry.channel_incarnation);
    assert_eq!(retry.sequence, 0);
}

#[test]
fn branch_eviction_cancels_and_reopens_relay_channel_generations() {
    let services = test_relay_boundary_services();
    let node = ClusterNodeName::parse("node-2").expect("valid node name");
    let relay = RelayName::parse("notifications").expect("valid relay name");
    let branch = string_branch_key("tenant", "acme");
    let ingress = services.ingress_slot(&branch, Unit::SINGLE);
    let outbound = services.outbound_slot(
        &node,
        &relay,
        RelayPayloadKind::Routed,
        &branch,
        Unit::SINGLE,
    );
    let first_delivery = outbound.next_delivery();

    services.remove_branch_slots(&branch);

    assert!(ingress.cancellation().is_cancelled());
    assert!(outbound.cancellation().is_cancelled());
    let reopened = services.outbound_slot(
        &node,
        &relay,
        RelayPayloadKind::Routed,
        &branch,
        Unit::SINGLE,
    );
    let reopened_delivery = reopened.next_delivery();
    assert!(!reopened.cancellation().is_cancelled());
    assert_ne!(
        first_delivery.channel_incarnation,
        reopened_delivery.channel_incarnation
    );
    assert_eq!(reopened_delivery.sequence, 0);
}

#[nervix_primitives::test]
async fn partition_drains_count_their_own_transit_and_queues_while_the_domain_keeps_the_aggregate()
{
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named::<RelayName>("orders");
    let partitioning = RelayPartitioning::of_partitions(
        nervix_models::ResolvedParametrizerPartitions::Direct(nonzero!(2u16)),
    );
    let services = RelayBoundaryServices::new(
        RelayBoundaryFanout::branch_collapse_with_capacity(nonzero!(2usize)),
        0,
        0,
        Vec::new(),
        None,
        partitioning,
        Arc::new(crate::runtime_ack::AckRootTracker::default()),
    );
    runtime.inner.relay_boundary_fanouts.insert(
        DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone()),
        services.fanout.clone(),
    );
    let first = Unit::partition(0);
    let second = Unit::partition(1);
    let (mut receiver, _buffer) =
        services.activate_owner_buffer(second, relay_metrics(&runtime, &domain, &relay));
    let status = |unit| {
        runtime.entity_drain_status(
            &domain,
            std::slice::from_ref(&relay),
            &nervix_models::EntityGateTargets::Units(vec![NodeUnitRef::new(
                NodeRef::new(ModelKind::Relay, &relay),
                unit,
            )]),
            EntityGatePurpose::OwnershipHandoff,
        )
    };
    services
        .enqueue_owner_batch(&quiesce_test_batch(), second)
        .await
        .assured("the owner buffer admits one batch");
    assert!(status(first).is_drained());
    assert_eq!(status(second).buffered_relay_batches, 1);
    assert_eq!(services.fanout.outstanding_work_len(), 1);
    assert!(matches!(receiver.try_recv(), RelayTryRecv::Batch(_)));
    let completion = services.begin_owner_batch_completion(second);
    assert_eq!(
        status(second).buffered_relay_batches,
        1,
        "dequeue never hides a batch still being handed on"
    );
    drop(completion);
    assert!(status(second).is_drained());
    assert_eq!(services.fanout.outstanding_work_len(), 0);

    let _common = services.add_local_runtime_consumer(AckMode::Detached);
    let mut scoped = services.add_local_unit_runtime_consumer(AckMode::Detached, second);
    services
        .dispatch_local_runtime_consumers(second, &quiesce_test_batch())
        .await
        .assured("the second partition reaches its own and common consumers");
    assert!(status(first).is_drained());
    assert_eq!(status(second).buffered_relay_batches, 1);
    assert!(matches!(scoped.try_recv(), RelayTryRecv::Batch(_)));
    assert!(
        status(second).is_drained(),
        "a common consumer keeps its own lifecycle"
    );
    assert_eq!(
        services.fanout.outstanding_work_len(),
        1,
        "the whole-domain drain still sees the common consumer's batch"
    );
}
