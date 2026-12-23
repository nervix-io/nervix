//! Regressions of a batch's way to another node, and of what a drop and a drain count.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** When the way to a relay's owner or to its readers on another node ends and when it goes
//!   on, the identities of the delivery channels, and which of a relay's partitions a batch counts
//!   for.
//! - **Depends on.** The production relay boundary and its shared test helpers.
//! - **Must not know.** Connector drivers, guest state or application transactions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use ahash::HashSet;
use futures_util::FutureExt as _;
use nervix_models::NodeUnitRef;

use super::*;
use crate::runtime::relay_unit::RemoteRoute;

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

/// A forced recovery ends the way to the owner a relay lost, and what is on it, before it installs
/// the new owner. Until then no sender finds an owner. The way to an owner that stays goes on.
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
    let recovered =
        RelayOwnerRoutes::single(named(if lost { "node-3" } else { "node-2" }));

    services.end_lost_owner_routes(&recovered);
    assert_eq!(former.cancellation().is_cancelled(), lost);
    assert_eq!(former.route_withdrawn().now_or_never().is_some(), lost);
    assert_eq!(services.owner_of(Unit::SINGLE).is_none(), lost);

    services.replace_owner_routes(&recovered, RouteChange::Planned);
    let way = bound.part().ingress(&unit.owner_route());
    assert!(!way.cancellation().is_cancelled());
    assert_eq!(StdArc::ptr_eq(&way, &former), !lost);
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
    let ways = ["node-2", "node-3", "node-4"].map(|node| {
        events
            .route_to(node)
            .expect("a reader runs there")
            .slot()
    });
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
