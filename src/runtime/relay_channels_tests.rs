//! Relay channel lifetime properties over the production publication owner.
//!
//! Layer: test harness.
//! - **Owns.** Retained identity, cancellation, sequence and bounded churn assertions.
//! - **Depends on.** RelayChannels and typed runtime branch identities.
//! - **Must not know.** Socket transport or publication backend internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "the test harness creates and retires independent production owners"
    )
)]

use super::*;

fn channel() -> RelayOutboundChannel {
    RelayOutboundChannel {
        node_id: ClusterNodeName::parse("node-2").expect("valid peer"),
        relay: RelayName::parse("events").expect("valid relay"),
        kind: RelayPayloadKind::Routed,
    }
}

#[test]
fn retained_branches_follow_routes_but_never_follow_recreated_incarnations() {
    let channels = RelayChannels::default();
    let key = string_branch_key("tenant", "acme");
    let branch = channels.bind_relay(&key, Unit::SINGLE);
    let ingress = branch.ingress();
    let outbound = branch.outbound(channel());
    assert!(StdArc::ptr_eq(
        &branch,
        &channels.bind_relay(&key, Unit::SINGLE)
    ));
    assert!(StdArc::ptr_eq(&outbound, &branch.outbound(channel())));
    channels.replace_owner_of(&[Unit::SINGLE]);
    assert!(ingress.cancellation().is_cancelled());
    assert!(outbound.cancellation().is_cancelled());
    let current = branch.ingress();
    assert!(!current.cancellation().is_cancelled());
    channels.retire_branch(&key);
    assert!(current.cancellation().is_cancelled());
    assert!(branch.is_retired());
    assert!(branch.ingress().cancellation().is_cancelled());
    let recreated = channels.bind_relay(&key, Unit::SINGLE);
    assert!(!StdArc::ptr_eq(&branch, &recreated));
    assert!(!recreated.ingress().cancellation().is_cancelled());
    channels.retire_all();
    assert!(recreated.is_retired());
    assert!(recreated.ingress().cancellation().is_cancelled());
    assert!(channels.branches.load().is_empty());
}

#[test]
fn bolero_relay_sequences_preserve_exact_lifetimes_and_order() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(64)
        .for_each(|bytes: &[u8]| {
            // Two partitions of one relay: eta lands in partition 0 of 2 and acme in partition 1.
            let units = [Unit::partition(0), Unit::partition(1)];
            let channels = RelayChannels::for_units(&units);
            let keys = [
                (string_branch_key("tenant", "eta"), Unit::partition(0)),
                (string_branch_key("tenant", "acme"), Unit::partition(1)),
            ];
            let mut retained = Vec::new();
            let mut last = HashMap::default();
            for byte in bytes {
                let (key, unit) = &keys[usize::from(byte / 5) % keys.len()];
                match byte % 5 {
                    0 | 1 => {
                        let branch = channels.bind_relay(key, *unit);
                        let slot = branch.outbound(channel());
                        let delivery = slot.next_delivery();
                        if let Some(previous) =
                            last.insert(delivery.channel_incarnation, delivery.sequence)
                        {
                            assert_eq!(delivery.sequence, previous + 1);
                        } else {
                            assert_eq!(delivery.sequence, 0);
                        }
                        retained.push((key.clone(), *unit, branch, slot));
                    }
                    2 => {
                        // Replacing one partition's owner cancels the channels of exactly that
                        // partition's branches.
                        let live_elsewhere = retained
                            .iter()
                            .filter(|(_, owner, _, slot)| {
                                owner != unit && !slot.cancellation().is_cancelled()
                            })
                            .count();
                        channels.replace_owner_of(&[*unit]);
                        for (_, owner, _, slot) in &retained {
                            if owner == unit {
                                assert!(slot.cancellation().is_cancelled());
                            }
                        }
                        let still_live = retained
                            .iter()
                            .filter(|(_, owner, _, slot)| {
                                owner != unit && !slot.cancellation().is_cancelled()
                            })
                            .count();
                        assert_eq!(still_live, live_elsewhere);
                    }
                    3 => {
                        channels.retire_branch(key);
                        for (selected, _, branch, slot) in &retained {
                            if selected == key {
                                assert!(branch.is_retired());
                                assert!(slot.cancellation().is_cancelled());
                            }
                        }
                    }
                    _ => {
                        channels.replace_destinations();
                        for (_, _, _, slot) in &retained {
                            assert!(slot.cancellation().is_cancelled());
                        }
                    }
                }
                assert!(channels.branches.load().len() <= keys.len());
                for branch in channels.branches.load().values() {
                    assert!(branch.routes().destinations.load().len() <= 1);
                }
            }
            channels.retire_all();
            assert!(
                retained
                    .iter()
                    .all(|(_, _, branch, slot)| branch.is_retired()
                        && slot.cancellation().is_cancelled())
            );
        });
}

/// Whether `slot` has learned that failover replaced the owner it delivers to.
fn route_withdrawn(slot: &RelayOutboundSlot) -> bool {
    use futures_util::FutureExt as _;
    slot.route_withdrawn().now_or_never().is_some()
}

/// Only a forced swap that moves a unit's owner withdraws the unit's route, and only the ingress,
/// which delivers to that owner, learns it. A route a successor replaces, one a forced swap retires
/// because only consumers moved, and one a retiring relay ends are not withdrawn.
#[nervix_primitives::test]
async fn only_a_forced_swap_that_moves_the_owner_withdraws_its_route() {
    let channels = RelayChannels::default();
    let branch = channels.bind_relay(&None, Unit::SINGLE);

    let replaced = branch.ingress();
    channels.replace_owner_of(&[Unit::SINGLE]);
    assert!(replaced.cancellation().is_cancelled());
    assert!(
        !route_withdrawn(&replaced),
        "a successor replaced the route"
    );

    let consumers_moved = branch.ingress();
    channels.fence_routing_of(&[Unit::SINGLE], &[], &[]);
    assert!(consumers_moved.cancellation().is_cancelled());
    assert!(
        !route_withdrawn(&consumers_moved),
        "the forced swap moved only the unit's consumers"
    );

    channels.replace_owner_of(&[Unit::SINGLE]);
    let owner_moved = branch.ingress();
    let outbound = branch.outbound(channel());
    assert!(!route_withdrawn(&owner_moved));
    channels.fence_routing_of(&[Unit::SINGLE], &[Unit::SINGLE], &[]);
    assert!(owner_moved.cancellation().is_cancelled());
    assert!(
        route_withdrawn(&owner_moved),
        "the forced swap moved the owner"
    );
    assert!(outbound.cancellation().is_cancelled());
    assert!(
        !route_withdrawn(&outbound),
        "only the ingress delivers to the owner"
    );

    channels.replace_owner_of(&[Unit::SINGLE]);
    let retiring = branch.ingress();
    channels.retire_all();
    assert!(retiring.cancellation().is_cancelled());
    assert!(
        !route_withdrawn(&retiring),
        "a retiring relay withdraws nothing"
    );
}

#[test]
fn withdrawal_releases_the_branch_after_its_last_producer_ends() {
    let channels = RelayChannels::default();
    let key = string_branch_key("tenant", "acme");
    let retained = channels.bind_producer(&key, Unit::SINGLE);
    let weak = StdArc::downgrade(&retained);
    channels.release_producer(&key, &retained);
    assert!(weak.upgrade().is_some());
    drop(retained);
    assert!(weak.upgrade().is_none());
}

#[test]
fn a_relays_routes_outlive_its_local_producers() {
    let channels = RelayChannels::default();
    let key = string_branch_key("tenant", "acme");
    let producer = channels.bind_producer(&key, Unit::SINGLE);
    let relay = channels.bind_relay(&key, Unit::SINGLE);
    let outbound = relay.outbound(channel());
    assert!(StdArc::ptr_eq(&producer, &relay));

    channels.release_producer(&key, &producer);
    assert!(!outbound.cancellation().is_cancelled());
    assert!(StdArc::ptr_eq(
        &relay,
        &channels.bind_relay(&key, Unit::SINGLE)
    ));

    channels.retire_branch(&key);
    assert!(outbound.cancellation().is_cancelled());
}

#[nervix_primitives::test]
async fn retirement_ends_a_queued_channel_wait_without_waiting_for_its_holder() {
    use futures_util::FutureExt as _;
    let channels = RelayChannels::default();
    let branch = channels.bind_relay(&None, Unit::SINGLE);
    let slot = branch.outbound(channel());
    let holder = slot
        .lock_for_delivery()
        .await
        .expect("active channel grants its gate");
    let waiter = slot.lock_for_delivery();
    tokio::pin!(waiter);
    assert!(waiter.as_mut().now_or_never().is_none());
    channels.retire_branch(&None);
    assert!(waiter.await.is_none());
    assert!(slot.lock_for_delivery().await.is_none());
    drop(holder);
}

#[test]
#[ignore = "same-host retained-channel latency, allocation and churn measurement"]
fn relay_channel_cost() {
    let channels = RelayChannels::default();
    let key = string_branch_key("tenant", "acme");
    let branch = channels.bind_relay(&key, Unit::SINGLE);
    let allocated = tikv_jemalloc_ctl::thread::allocatedp::read().expect("server uses jemalloc");
    let deallocated =
        tikv_jemalloc_ctl::thread::deallocatedp::read().expect("server uses jemalloc");
    let read_counter = |counter: tikv_jemalloc_ctl::thread::ThreadLocal<u64>| {
        // SAFETY: Only the two counters acquired by this synchronous test are read on its own
        // thread, before that thread starts cleanup.
        unsafe { counter.get() }
    };
    let retained = branch.ingress();
    let references = StdArc::strong_count(&retained);
    let selected = branch.ingress();
    assert_eq!(StdArc::strong_count(&retained), references + 1);
    drop(selected);
    for retained_branch in [false, true] {
        for sample in 0..5 {
            let mut timings = Vec::with_capacity(10_000);
            let before = read_counter(allocated);
            let whole = Instant::now();
            for _ in 0..10_000 {
                let start = Instant::now();
                let slot = if retained_branch {
                    branch.ingress()
                } else {
                    channels.bind_relay(&key, Unit::SINGLE).ingress()
                };
                std::hint::black_box(slot);
                timings.push(start.elapsed().as_nanos());
            }
            let elapsed = whole.elapsed();
            let bytes = read_counter(allocated) - before;
            timings.sort_unstable();
            println!(
                "relay-channel retained_branch={retained_branch} sample={sample} operations=10000 \
                 ns_per_operation={} p50_ns={} p95_ns={} p99_ns={} allocated_bytes={bytes}",
                elapsed.as_nanos() / 10_000,
                timings[5000],
                timings[9500],
                timings[9900]
            );
            assert_eq!(bytes, 0, "an established selection allocates no bytes");
        }
    }
    let allocated_before = read_counter(allocated);
    let freed_before = read_counter(deallocated);
    let start = Instant::now();
    for _ in 0..10_000 {
        channels.retire_branch(&key);
        let current = channels.bind_relay(&key, Unit::SINGLE);
        std::hint::black_box(current.outbound(channel()));
        assert_eq!(channels.branches.load().len(), 1);
    }
    channels.retire_branch(&key);
    let allocated_churn = read_counter(allocated) - allocated_before;
    let freed_churn = read_counter(deallocated) - freed_before;
    println!(
        "relay-channel-churn cycles=10000 ns_per_cycle={} allocated_bytes={allocated_churn} \
         deallocated_bytes={freed_churn} live_branches={}",
        start.elapsed().as_nanos() / 10_000,
        channels.branches.load().len()
    );
    assert!(channels.branches.load().is_empty());
}

/// A forced swap that moves a unit away from this node ends the unit's owner here once that owner
/// has handed on what it holds. The channels it does that along stay open, and each receiver learns
/// that it is withdrawn from this owner, whether a branch reaches it before the swap says so or
/// after. The ingress learns nothing: it names the owner. Neither does another unit, whose owner
/// stays.
#[nervix_primitives::test]
async fn withdrawing_a_leaving_owners_receivers_keeps_its_channels_open() {
    use nervix_models::{ClusterNodeIdentity, ClusterNodeIncarnation};
    let (leaving, staying) = (Unit::partition(0), Unit::partition(1));
    let channels = RelayChannels::for_units(&[leaving, staying]);
    let branch = channels.bind_relay(&string_branch_key("tenant", "eta"), leaving);
    let sibling = channels.bind_relay(&string_branch_key("tenant", "acme"), staying);
    let domain = DomainName::parse("sales").expect("valid domain");
    let relay = RelayName::parse("events").expect("valid relay");
    let node = ClusterNodeName::parse("node-2").expect("valid node");
    let mut index = SubscriptionInterestIndex::default();
    index.record(
        "sales",
        "events",
        &ClusterNodeIdentity::new(node.clone(), ClusterNodeIncarnation::new(1)),
        1,
    );
    let snapshot = StdArc::new(index);
    let subscriber = |branch: &RelayBranchChannels| {
        branch
            .subscriptions(snapshot.clone(), &domain, &relay)
            .slot(&node, &relay)
            .expect("live subscriber has a slot")
    };
    let consumer = branch.outbound(channel());
    let subscribed = subscriber(&branch);

    channels.withdraw_receivers_of(&BTreeSet::from([leaving]));

    let first_reached_after = branch.outbound(RelayOutboundChannel {
        node_id: ClusterNodeName::parse("node-3").expect("valid peer"),
        ..channel()
    });
    for receiver in [&consumer, &subscribed, &first_reached_after] {
        assert!(!receiver.cancellation().is_cancelled());
        assert!(route_withdrawn(receiver));
    }
    let ingress = branch.ingress();
    assert!(!ingress.cancellation().is_cancelled());
    assert!(!route_withdrawn(&ingress));
    for receiver in [sibling.outbound(channel()), subscriber(&sibling)] {
        assert!(!route_withdrawn(&receiver), "the other unit's owner stays");
    }

    channels.replace_owner_of(&[leaving]);
    for receiver in [&consumer, &subscribed, &first_reached_after] {
        assert!(receiver.cancellation().is_cancelled());
    }
    for receiver in [branch.outbound(channel()), subscriber(&branch)] {
        assert!(!receiver.cancellation().is_cancelled());
        assert!(
            !route_withdrawn(&receiver),
            "the unit's next route withdraws nothing"
        );
    }
}

#[test]
fn subscription_generations_preserve_equal_interests_and_release_withdrawn_peers() {
    use nervix_models::{ClusterNodeIdentity, ClusterNodeIncarnation};
    let channels = RelayChannels::default();
    let branch = channels.bind_relay(&None, Unit::SINGLE);
    let domain = DomainName::parse("sales").expect("valid domain");
    let relay = RelayName::parse("events").expect("valid relay");
    let node = ClusterNodeName::parse("node-2").expect("valid node");
    let identity = ClusterNodeIdentity::new(node.clone(), ClusterNodeIncarnation::new(1));
    let mut index = SubscriptionInterestIndex::default();
    index.record("sales", "events", &identity, 1);
    let snapshot = StdArc::new(index);
    let first = branch.subscriptions(snapshot.clone(), &domain, &relay);
    assert!(StdArc::ptr_eq(
        &first,
        &branch.subscriptions(snapshot, &domain, &relay)
    ));
    let slot = first
        .slot(&node, &relay)
        .expect("live subscriber has a slot");
    let mut index = SubscriptionInterestIndex::default();
    index.record("sales", "events", &identity, 1);
    let equal = branch.subscriptions(StdArc::new(index), &domain, &relay);
    assert!(StdArc::ptr_eq(
        &slot,
        &equal.slot(&node, &relay).expect("same live subscriber")
    ));
    assert!(!slot.cancellation().is_cancelled());
    let replacement = ClusterNodeIdentity::new(node.clone(), ClusterNodeIncarnation::new(2));
    let mut index = SubscriptionInterestIndex::default();
    index.record("sales", "events", &replacement, 2);
    let renewed = branch.subscriptions(StdArc::new(index), &domain, &relay);
    assert!(slot.cancellation().is_cancelled());
    let current = renewed
        .slot(&node, &relay)
        .expect("replacement subscriber is live");
    assert!(!current.cancellation().is_cancelled());
    let empty = branch.subscriptions(
        StdArc::new(SubscriptionInterestIndex::default()),
        &domain,
        &relay,
    );
    assert!(empty.slots.is_empty());
    assert!(current.cancellation().is_cancelled());
    for generation in 1..=256 {
        let node =
            ClusterNodeName::parse(&format!("peer-{generation}")).expect("valid generated node");
        let identity =
            ClusterNodeIdentity::new(node.clone(), ClusterNodeIncarnation::new(generation));
        let mut index = SubscriptionInterestIndex::default();
        index.record("sales", "events", &identity, generation);
        let selected = branch.subscriptions(StdArc::new(index), &domain, &relay);
        assert_eq!(selected.slots.len(), 1);
        assert!(
            !selected
                .slot(&node, &relay)
                .expect("one live peer")
                .cancellation()
                .is_cancelled()
        );
    }
    channels.retire_all();
    assert!(branch.is_retired());
}
