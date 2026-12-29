//! Regressions of a batch's ways to other nodes, and of what a drop and a drain count.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** When the way to a relay's owner or to its readers on another node ends and when it goes
//!   on, that no node's refusal reaches the ways to the others, the identities of the delivery
//!   channels, and which of a relay's partitions a batch counts for.
//! - **Depends on.** The production relay boundary, authenticated loopback transports between nodes
//!   and the boundary's shared test helpers.
//! - **Must not know.** Connector drivers, guest state or application transactions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use ahash::HashSet;
use futures_util::FutureExt as _;
use nervix_interconnect::TransportOptions;
use nervix_models::NodeUnitRef;

use super::*;
use crate::runtime::{relay_unit::RemoteRoute, test_fixtures::delivering_nodes::DeliveringNode};

/// A drop reports each message its relay still held, once. What a reader took is the reader's by
/// then, and what a reader dropped in the same change left unread is the relay's.
#[nervix_primitives::test]
async fn relay_drop_counts_the_copy_a_consumer_leaves_in_the_queue() {
    let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
    let mut attached = relay.reader("attached", AckMode::Attached);
    let mut detached = relay.reader("detached", AckMode::Detached);
    relay
        .send(&quiesce_test_batch())
        .await
        .expect("both runtime consumers have room");

    let taken = attached
        .recv()
        .await
        .expect("the attached consumer takes its copy");
    taken.ack_success();
    assert!(taken.relay_hold.is_none(), "a consumer owns what it took");
    let held = relay.services.fanout.held_messages();
    held.capture_departures();
    assert!(
        detached.depart_releasing().is_empty(),
        "the dropped relay reports the batch, so the consumer does not"
    );
    let discarded = held.discard();
    assert_eq!(discarded.len(), 1);
    assert_eq!(discarded[0].message_count(), Some(1));
}

/// The routes a forced recovery installs end the way to the owner a relay lost, and what is on it
/// goes on without that owner's answer. The way to an owner that stays goes on.
#[rstest::rstest]
#[case::the_owner_stays(false)]
#[case::the_owner_is_lost(true)]
fn a_forced_recovery_ends_only_the_way_to_a_lost_owner(#[case] lost: bool) {
    let services = test_relay_boundary_services();
    services.replace_owner_routes(
        &RelayOwnerRoutes::single(named("node-2")),
        RouteChange::Planned,
    );
    let unit = services
        .unit(Unit::SINGLE)
        .expect("an unparametrized relay is one unit");
    let bound = services
        .bind_part(&None, None)
        .expect("an unparametrized relay has its part");
    let former = bound.part().ingress(&unit.owner_route());
    let recovered = RelayOwnerRoutes::single(named(if lost { "node-3" } else { "node-2" }));

    services.replace_owner_routes(&recovered, RouteChange::Forced);

    assert_eq!(former.cancellation().is_cancelled(), lost);
    assert_eq!(former.route_withdrawn().now_or_never().is_some(), lost);
    let way = bound.part().ingress(&unit.owner_route());
    assert!(!way.cancellation().is_cancelled());
    assert_eq!(StdArc::ptr_eq(&way, &former), !lost);
}

/// A committed revision that leaves a relay's owner where it is still becomes the one the relay's
/// route names, so a delivery never names an older revision than its sender installed. The way to
/// the owner that stays goes on, and whoever waits for a later route learns of this one.
#[test]
fn a_revision_that_keeps_an_owner_is_the_one_its_route_names() {
    let owner = named::<ClusterNodeName>("node-2");
    let services = relay_owned_by(&owner, Some(4));
    let unit = services
        .unit(Unit::SINGLE)
        .expect("an unparametrized relay is one unit");
    let bound = services
        .bind_part(&None, None)
        .expect("an unparametrized relay has its part");
    let former = unit.owner_route();
    let way = bound.part().ingress(&former);

    services.replace_owner_routes(
        &RelayOwnerRoutes::single(owner.clone()).at_revision(Some(5)),
        RouteChange::Planned,
    );

    let route = unit.owner_route();
    assert_eq!(route.owner(), Some(&owner));
    assert_eq!(route.installed_by(), Some(5));
    assert!(former.replaced().is_cancelled());
    assert!(unit.is_current_route(&former), "the way goes on");
    assert!(!way.cancellation().is_cancelled());
    assert!(StdArc::ptr_eq(&bound.part().ingress(&route), &way));
}

/// A revision this node applied in full confirms the route that stands, and only that. It installs
/// none where none is, never takes one back to an earlier revision, and leaves alone one that ended.
#[test]
fn an_applied_revision_confirms_only_a_route_that_stands() {
    let services = test_relay_boundary_services();
    let unit = services
        .unit(Unit::SINGLE)
        .expect("an unparametrized relay is one unit");
    let nowhere = unit.owner_route();
    unit.confirm_route(Some(3));
    assert_eq!(unit.owner_route().installed_by(), None);
    assert!(!nowhere.replaced().is_cancelled());

    services.replace_owner_routes(
        &RelayOwnerRoutes::single(named("node-2")).at_revision(Some(4)),
        RouteChange::Planned,
    );
    let installed = unit.owner_route();
    for not_later in [Some(4), Some(3), None] {
        unit.confirm_route(not_later);
        assert_eq!(unit.owner_route().installed_by(), Some(4));
    }
    assert!(!installed.replaced().is_cancelled());

    unit.confirm_route(Some(6));
    let confirmed = unit.owner_route();
    assert_eq!(confirmed.installed_by(), Some(6));
    assert!(confirmed.is_same_way(&installed));
    assert!(installed.replaced().is_cancelled());

    unit.end_owner_route();
    unit.confirm_route(Some(7));
    assert_eq!(unit.owner_route().installed_by(), Some(6));
    assert!(!confirmed.replaced().is_cancelled());
}

/// This node is behind a route of another node while neither the revision that installed its own
/// route nor the newest one it applied in full reaches the revision that route came from.
#[rstest::rstest]
#[case::no_revision_installed_the_route(None, Some(1), Some(1), false)]
#[case::nothing_installed_yet(Some(2), None, None, true)]
#[case::both_older(Some(2), Some(1), Some(1), true)]
#[case::the_route_is_there_before_the_node(Some(2), Some(2), Some(1), false)]
#[case::the_node_is_there_without_a_new_route(Some(2), Some(1), Some(2), false)]
#[case::the_node_is_there_and_never_had_a_route(Some(2), None, Some(2), false)]
#[case::the_node_is_past_it(Some(2), Some(3), Some(3), false)]
fn a_node_is_behind_a_route_neither_its_own_route_nor_the_node_reaches(
    #[case] followed: Option<u64>,
    #[case] installed_by: Option<u64>,
    #[case] applied: Option<u64>,
    #[case] behind: bool,
) {
    let services = relay_owned_by(&named("node-2"), installed_by);
    let unit = services
        .unit(Unit::SINGLE)
        .expect("an unparametrized relay is one unit");

    assert_eq!(unit.owner_route().is_behind(followed, applied), behind);
}

/// An unparametrized relay whose route the revision `installed_by` installed, to `owner`.
fn relay_owned_by(
    owner: &ClusterNodeName,
    installed_by: Option<u64>,
) -> Arc<RelayBoundaryServices> {
    let services = test_relay_boundary_services();
    services.replace_owner_routes(
        &RelayOwnerRoutes::single(owner.clone()).at_revision(installed_by),
        RouteChange::Planned,
    );
    services
}

/// A relay `events` and the graph nodes that read it on other cluster nodes.
struct EventsRelay {
    services: Arc<RelayBoundaryServices>,
}

impl EventsRelay {
    async fn read_by(readers: &[(&str, &str, AckMode)]) -> Self {
        let events = Self {
            services: test_relay_boundary_services(),
        };
        events.replace(readers, RouteChange::Planned).await;
        events
    }

    /// Installs `readers`, each with its cluster node, its name and its mode.
    async fn replace(&self, readers: &[(&str, &str, AckMode)], change: RouteChange) {
        let mut consumers = RemoteRuntimeConsumers::default();
        for (node, reader, mode) in readers {
            consumers.add(
                Some(&named(node)),
                &test_reader(reader),
                *mode,
                ReadUnits::Every,
            );
        }
        self.services
            .replace_remote_runtime_consumers(
                &domain("default"),
                &named("events"),
                &consumers,
                change,
            )
            .await;
    }

    fn route_to(&self, node: &str) -> Option<Arc<RemoteRoute>> {
        self.services
            .unit(Unit::SINGLE)
            .expect("an unparametrized relay is one unit")
            .remote_readers()
            .routes()
            .find(|route| *route.target() == named(node))
            .cloned()
    }
}

/// A change of a relay's readers withdraws the way to a node that lost one, with the batches on it,
/// because each may name the reader that left. A node whose readers stay keeps its way, although
/// one of them answers differently from now on or another joins it.
#[nervix_primitives::test]
async fn a_change_of_readers_withdraws_only_the_way_to_a_node_that_lost_one() {
    let events = EventsRelay::read_by(&[
        ("node-2", "audit", AckMode::Attached),
        ("node-3", "billing", AckMode::Attached),
        ("node-4", "search", AckMode::Attached),
        ("node-4", "archive", AckMode::Attached),
    ])
    .await;
    let way_to = |node: &str| {
        let route = events.route_to(node).expect("a reader runs there");
        (route.slot(), route)
    };
    let (to_audit, _) = way_to("node-2");
    let (to_billing, _) = way_to("node-3");
    let (to_search, _) = way_to("node-4");

    events
        .replace(
            &[
                ("node-3", "billing", AckMode::Detached),
                ("node-3", "audit", AckMode::Detached),
                ("node-4", "search", AckMode::Attached),
            ],
            RouteChange::Forced,
        )
        .await;

    for left in [&to_audit, &to_search] {
        assert!(left.cancellation().is_cancelled());
        assert!(left.route_withdrawn().now_or_never().is_some());
    }
    assert!(!to_billing.cancellation().is_cancelled());
    assert!(to_billing.route_withdrawn().now_or_never().is_none());
    assert!(events.route_to("node-2").is_none());
    let (_, billing) = way_to("node-3");
    assert_eq!(billing.mode(), AckMode::Detached);
    assert_eq!(billing.readers().len(), 2);
    let (next_to_search, _) = way_to("node-4");
    assert!(!next_to_search.cancellation().is_cancelled());
}

/// Each node that reads a relay gets the relay's batches on a way of its own. One that refuses a batch
/// fails its records for their sources, and the reader on another node still gets the batch, although
/// nobody waits for that reader's answer.
#[nervix_primitives::test]
async fn a_node_that_refuses_a_batch_keeps_it_from_no_reader_elsewhere() {
    let node = DeliveringNode::start().await;
    let mut refusing = node
        .run_of(&named("node-2"), TransportOptions::default())
        .await;
    let mut other = node
        .run_of(&named("node-3"), TransportOptions::default())
        .await;
    let mut readers = RemoteRuntimeConsumers::default();
    for (name, reader, mode) in [
        ("node-2", "billing", AckMode::Attached),
        ("node-3", "audit", AckMode::Detached),
    ] {
        readers.add(
            Some(&named(name)),
            &test_reader(reader),
            mode,
            ReadUnits::Every,
        );
    }
    let services = RelayBoundaryServices::new(
        RelayBoundaryFanout::unparametrized_with_capacity(NonZeroUsize::MIN),
        &readers,
        Some(node.dispatcher.clone()),
        RelayPartitioning::Whole,
        Arc::new(crate::runtime_ack::AckRootTracker::default()),
    );
    services.replace_owner_routes(
        &RelayOwnerRoutes::single(named("node-1")),
        RouteChange::Planned,
    );
    let refusal = RelayRefusal::ReaderEnded.to_string();
    let first_record = |payload: &RelayPayload| match &payload.route {
        RelayPayloadRoute::Routed(routed) => routed.first,
        route => panic!("a relay's owner routes its batches to their readers: {route:?}"),
    };

    for value in 1..=3 {
        let (acks, completion) = AckSet::root();
        let batch = valued_batch(None, value, acks);
        node.runtime
            .ingest_stream_boundary_message(&domain("default"), &named("orders"), &services, &batch)
            .await
            .expect("the relay takes the batch");
        batch.ack_success();

        let refused = refusing.take_next().await;
        let refused_record = first_record(&refused.payload);
        refusing.refuse(refused, &refusal).await;
        let AckOutcome::NoAck(reason) = completion.wait().await else {
            panic!("the refusal of its attached reader fails the record");
        };
        assert!(reason.contains(&refusal), "{reason}");
        assert_eq!(first_record(&other.admit_next().await), refused_record);
    }
    refusing.stop_with_nothing_more().await;
    other.stop_with_nothing_more().await;
}

/// A drop takes the readers it destroyed out of the relay's ways and leaves what is under way alone,
/// also to a node that has no reader left: that node counts the share of a dropped reader as done.
#[nervix_primitives::test]
async fn a_drop_withdraws_readers_without_ending_what_is_on_its_way() {
    let events = EventsRelay::read_by(&[
        ("node-2", "audit", AckMode::Attached),
        ("node-2", "billing", AckMode::Detached),
        ("node-3", "audit", AckMode::Attached),
        ("node-4", "billing", AckMode::Detached),
    ])
    .await;
    let ways = ["node-2", "node-3", "node-4"]
        .map(|node| events.route_to(node).expect("a reader runs there").slot());
    let mut dropped = HashSet::default();
    dropped.insert(test_reader("audit"));

    events
        .services
        .withdraw_dropped_remote_runtime_consumers(&dropped);

    let kept = events
        .route_to("node-2")
        .expect("another reader still runs there");
    assert_eq!(kept.mode(), AckMode::Detached);
    assert_eq!(kept.readers().len(), 1);
    assert!(events.route_to("node-3").is_none());
    assert!(events.route_to("node-4").is_some());
    for way in &ways {
        assert!(!way.cancellation().is_cancelled());
        assert!(way.route_withdrawn().now_or_never().is_none());
    }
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

/// Each partition of a relay counts what its own part and readers hold, so a move of one partition
/// waits for nobody else's batches. The whole relay counts every reader's.
#[nervix_primitives::test]
async fn partition_drains_count_their_own_batches_while_the_domain_keeps_the_aggregate() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let relay = named::<RelayName>("orders");
    let partitioning = RelayPartitioning::of_partitions(
        nervix_models::ResolvedParametrizerPartitions::Direct(nonzero!(2u16)),
    );
    let key = string_branch_key("tenant", "acme");
    let own = partitioning
        .unit_of(&key)
        .expect("the key names a relay unit");
    let [other] = [Unit::partition(0), Unit::partition(1)]
        .into_iter()
        .filter(|unit| *unit != own)
        .collect::<Vec<_>>()[..]
    else {
        panic!("one of the two partitions is not the key's");
    };
    let _partition = runtime.install_test_branch_partition(
        &domain,
        &followed_parametrizer(),
        own,
        named("node-1"),
        [(key.clone().expect("a concrete key"), 1)],
    );
    let services = test_partitioned_services_of(
        RelayBoundaryFanout::parametrized_with_capacity(
            &runtime,
            &domain,
            &followed_parametrizer(),
            &relay,
            NonZeroUsize::MIN,
        ),
        partitioning,
    );
    runtime.inner.relay_boundary_fanouts.insert(
        DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone()),
        services.fanout.clone(),
    );
    let mut common = services
        .fanout
        .register_reader(&test_reader("common"), AckMode::Detached);
    let mut scoped =
        services
            .fanout
            .register_unit_reader(&test_reader("scoped"), AckMode::Detached, own);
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
    let batch = RelayRecordBatch::single(
        test_schema(&[("value", ParseAsType::I64)]),
        key,
        test_runtime_row([("value".to_string(), RuntimeValue::I64(1))]),
        AckSet::empty(),
    )
    .expect("the fixture batch builds");

    runtime
        .ingest_stream_boundary_message(&domain, &relay, &services, &batch)
        .await
        .expect("the branch has room for one batch");

    assert!(status(other).is_drained());
    assert_eq!(status(own).buffered_relay_batches, 1);
    assert_eq!(services.fanout.outstanding_work_len(), 2);
    assert!(matches!(scoped.try_recv(), RelayTryRecv::Batch(_)));
    assert!(
        status(own).is_drained(),
        "a reader of the whole relay keeps its own lifecycle"
    );
    assert_eq!(
        services.fanout.outstanding_work_len(),
        1,
        "the whole-domain drain still sees the common reader's batch"
    );
    assert!(matches!(common.try_recv(), RelayTryRecv::Batch(_)));
    assert_eq!(services.fanout.outstanding_work_len(), 0);
}

/// Withdrawing receivers for a leaving unit cancels route-withdrawal tokens without ending the
/// unit's routes until the replacement routes are installed.
#[test]
fn withdrawing_receivers_marks_active_routes_withdrawn_without_ending_them() {
    use futures_util::FutureExt as _;

    let mut initial = RemoteRuntimeConsumers::default();
    initial.add(
        Some(&named::<ClusterNodeName>("node-2")),
        &NodeRef::new(ModelKind::Emitter, named::<ModelName>("sink-a")),
        AckMode::Attached,
        ReadUnits::Every,
    );
    initial.add(
        Some(&named::<ClusterNodeName>("node-3")),
        &NodeRef::new(ModelKind::Emitter, named::<ModelName>("sink-b")),
        AckMode::Attached,
        ReadUnits::Every,
    );
    let services = RelayBoundaryServices::new(
        RelayBoundaryFanout::unparametrized(NonZeroUsize::MIN, &test_held_memory()),
        &initial,
        None,
        RelayPartitioning::Whole,
        Arc::new(crate::runtime_ack::AckRootTracker::default()),
    );
    services.replace_owner_routes(
        &RelayOwnerRoutes::single(named("node-1")),
        RouteChange::Planned,
    );
    let unit = services
        .unit(Unit::SINGLE)
        .expect("whole relay declares its single unit");
    let receivers: Vec<_> = unit
        .remote_readers()
        .routes()
        .map(|route| route.slot())
        .collect();
    assert_eq!(receivers.len(), 2);

    let leaving = BTreeSet::from([Unit::SINGLE]);
    services.withdraw_receivers_of(&leaving);

    for receiver in &receivers {
        assert!(!receiver.cancellation().is_cancelled());
        assert!(receiver.route_withdrawn().now_or_never().is_some());
    }
}
