//! A transport keeps a dial target for every peer it is given.
//!
//! Layer: test harness.
//! - **Owns.** Assertions that the peer target table holds every peer registered or published to
//!   it, however many there are and however their registrations race, and that a replacement, an
//!   authentication or a restore keeps the targets whose endpoint it leaves unchanged.
//! - **Depends on.** The production transport state and its target table.
//! - **Must not know.** Membership, gossip or how the application chooses the peers it publishes.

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

/// Far more peers than the clusters the other transport tests build, so a table that kept only a
/// fixed number of them would lose some.
const PEERS: u16 = 100;

fn peer(index: u16) -> ClusterNodeName {
    ClusterNodeName::parse(&format!("peer-{index:03}"))
        .expect("the peer names are valid node names")
}

fn endpoint(index: u16) -> NodeEndpoint {
    NodeEndpoint::new("localhost", 7000 + index)
}

#[nervix_primitives::test]
async fn new_and_replaced_targets_start_with_the_last_committed_claim() {
    let fixture = crate::tests::bound_transports_with_options(TransportOptions::default()).await;
    let transport = &fixture.transport_a;
    let node = peer(0);
    let mut claim = nervix_arbitrary::Arbitrary::new(&[], nervix_arbitrary::Domain::Vocabulary)
        .node_capability_record();
    claim.identity = nervix_models::ClusterNodeIdentity::new(
        node.clone(),
        nervix_models::ClusterNodeIncarnation::new(1),
    );
    let records = BTreeMap::from([(node.clone(), claim.clone())]);
    transport.publish_peer_capabilities(&records);
    assert!(transport.peer_capability_records().is_empty());

    let restored = transport
        .inner
        .restore_outbound_target(node.clone(), endpoint(0));
    assert_eq!(restored, endpoint(0));
    assert_eq!(transport.peer_capability_records(), records);

    let replacement = transport.inner.install_outbound_target(
        node.clone(),
        endpoint(1),
        OutboundDial::Advertised,
    );
    assert_eq!(replacement.pool.capabilities.record(), Some(claim));
    transport.publish_peer_capabilities(&BTreeMap::new());
    assert!(replacement.pool.capabilities.record().is_none());
    transport.shutdown(crate::test_teardown_ceiling()).await;
    fixture
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

#[nervix_primitives::test]
async fn every_registered_peer_keeps_its_target_however_many_there_are() {
    let fixture = crate::tests::bound_transports_with_options(TransportOptions::default()).await;
    let state = &fixture.transport_a.inner;

    for index in 0..PEERS {
        state.install_outbound_target(peer(index), endpoint(index), OutboundDial::Advertised);
    }

    assert_eq!(state.targets.load().len(), usize::from(PEERS));
    fixture
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    fixture
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

#[nervix_primitives::test]
async fn every_published_peer_keeps_its_target_however_many_there_are() {
    let fixture = crate::tests::bound_transports_with_options(TransportOptions::default()).await;
    let mut endpoints = BTreeMap::new();
    for index in 0..PEERS {
        endpoints.insert(peer(index), endpoint(index));
    }

    fixture.transport_a.replace_outbound_targets(&endpoints);

    let registered = fixture
        .transport_a
        .inner
        .targets_in_node_order()
        .into_keys()
        .collect::<BTreeSet<_>>();
    let published = endpoints.into_keys().collect::<BTreeSet<_>>();
    assert_eq!(registered, published);
    fixture
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    fixture
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

#[nervix_primitives::test]
async fn a_replacement_retires_only_the_peers_it_withdraws_or_moves() {
    let fixture = crate::tests::bound_transports_with_options(TransportOptions::default()).await;
    let state = &fixture.transport_a.inner;
    let first = BTreeMap::from([
        (peer(0), endpoint(0)),
        (peer(1), endpoint(1)),
        (peer(2), endpoint(2)),
    ]);
    fixture.transport_a.replace_outbound_targets(&first);
    let before = state.targets_in_node_order();
    assert_eq!(
        before.keys().cloned().collect::<BTreeSet<_>>(),
        first.keys().cloned().collect::<BTreeSet<_>>()
    );

    let moved = NodeEndpoint::new("localhost", 9001);
    let second = BTreeMap::from([
        (peer(0), endpoint(0)),
        (peer(1), moved.clone()),
        (peer(3), endpoint(3)),
    ]);
    fixture.transport_a.replace_outbound_targets(&second);
    let after = state.targets_in_node_order();

    assert_eq!(
        after.keys().cloned().collect::<BTreeSet<_>>(),
        second.keys().cloned().collect::<BTreeSet<_>>(),
        "the withdrawn peer is retired and the new one is dialled"
    );
    let kept_before = before
        .get(&peer(0))
        .verified("the first key set asserted above holds peer-000");
    let kept_after = after
        .get(&peer(0))
        .verified("the second key set asserted above holds peer-000");
    assert!(
        Arc::ptr_eq(&kept_before.pool, &kept_after.pool),
        "a peer published again at the same endpoint keeps its pool and connections"
    );
    let moved_before = before
        .get(&peer(1))
        .verified("the first key set asserted above holds peer-001");
    let moved_after = after
        .get(&peer(1))
        .verified("the second key set asserted above holds peer-001");
    assert_eq!(moved_after.endpoint, moved);
    assert!(
        !Arc::ptr_eq(&moved_before.pool, &moved_after.pool),
        "a peer published at a new endpoint is dialled through a new pool"
    );
    fixture
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    fixture
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

/// A kept peer is neither retired nor moved by a replaced live set or a replaced set of targets that
/// leaves it out, however often that happens, and one that has no target gets it.
#[nervix_primitives::test]
async fn a_replacement_leaves_a_kept_peer_as_it_is() {
    let fixture = crate::tests::bound_transports_with_options(TransportOptions::default()).await;
    let transport = &fixture.transport_a;
    let state = &transport.inner;
    for index in 0..3 {
        transport.register_outbound_target(peer(index), endpoint(index));
    }
    let before = state.targets_in_node_order();

    let published = BTreeMap::from([(peer(2), endpoint(2))]);
    let elsewhere = NodeEndpoint::new("localhost", 9001);
    let kept = BTreeMap::from([
        (peer(0), endpoint(0)),
        (peer(1), elsewhere.clone()),
        (peer(2), elsewhere),
        (peer(3), endpoint(3)),
    ]);
    for _ in 0..2 {
        transport.keep_outbound_targets(&kept);
        transport.replace_live_nodes(&BTreeSet::from([peer(2)]));
        transport.replace_outbound_targets(&published);
    }
    let after = state.targets_in_node_order();

    for (index, what) in [
        (0, "a kept peer keeps its target"),
        (
            1,
            "a kept peer is not moved to the endpoint it would otherwise get",
        ),
        (2, "a published peer stays where it is published"),
    ] {
        let before = before
            .get(&peer(index))
            .verified("the peer was registered above");
        let after = after
            .get(&peer(index))
            .verified("the replacement publishes or keeps the peer");
        assert_eq!(after.endpoint, endpoint(index), "{what}");
        assert!(Arc::ptr_eq(&before.pool, &after.pool), "{what}");
    }
    let restored = after
        .get(&peer(3))
        .verified("the peer is kept without a target of its own");
    assert_eq!(restored.endpoint, endpoint(3));

    let moved = NodeEndpoint::new("localhost", 9002);
    transport.replace_outbound_targets(&BTreeMap::from([(peer(0), moved.clone())]));
    let targets = state.targets_in_node_order();
    let published = targets
        .get(&peer(0))
        .verified("the replacement publishes the peer");
    assert_eq!(
        published.endpoint, moved,
        "a published endpoint takes a kept peer's place"
    );

    transport.keep_outbound_targets(&BTreeMap::new());
    transport.replace_live_nodes(&BTreeSet::from([peer(0)]));
    assert_eq!(
        state
            .targets_in_node_order()
            .into_keys()
            .collect::<Vec<_>>(),
        vec![peer(0)],
        "a peer neither live nor kept any more is retired"
    );
    fixture
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    fixture
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

/// A kept peer that does not answer is dialled on the reconnect ladder. The peer's own gossip, and
/// the end of its keeping, dial it at once instead of waiting out the delay its silence stretched.
#[nervix_primitives::test]
async fn a_kept_peer_that_is_found_again_is_dialled_at_once() {
    let reconnect_delay = Duration::from_secs(3600);
    let options = TransportOptions {
        reconnect_backoff: reconnect_delay,
        max_reconnect_backoff: reconnect_delay,
        ..TransportOptions::default()
    };
    let dialled = |transport: &Transport| {
        let failures = transport.snapshot().counters.connection_failures;
        failures.iter().flatten().sum::<u64>()
    };
    let fixture = crate::tests::bound_transports_with_options(options).await;
    let transport = &fixture.transport_a;
    // Nothing listens there any more, so every dial fails and the next waits for an hour.
    let listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
        .await
        .assured("the test host offers a free port");
    let unused = listener
        .local_addr()
        .assured("a bound listener has an address")
        .port();
    drop(listener);
    let silent = NodeEndpoint::new("localhost", unused);
    let kept = BTreeMap::from([(peer(0), silent.clone())]);
    let slots: u64 = PoolClass::PRECONNECTED
        .iter()
        .map(|class| u64::try_from(class.connections_per_peer()).assured("a class has few slots"))
        .sum();
    let settle = async |expected: u64| {
        let settled = nervix_primitives::time::timeout(Duration::from_secs(30), async {
            while dialled(transport) < expected {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(
            settled.is_ok(),
            "{} dials failed, expected {expected}",
            dialled(transport)
        );
        assert_eq!(dialled(transport), expected);
    };

    transport.keep_outbound_targets(&kept);
    settle(slots).await;
    transport.keep_outbound_targets(&kept);
    transport.register_outbound_target(peer(0), silent);
    settle(2 * slots).await;
    transport.keep_outbound_targets(&BTreeMap::new());
    settle(3 * slots).await;

    fixture
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    fixture
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

#[nervix_primitives::test]
async fn an_authentication_at_the_registered_endpoint_keeps_its_target() {
    let fixture = crate::tests::bound_transports_with_options(TransportOptions::default()).await;
    let state = &fixture.transport_a.inner;
    let authenticated = PeerTarget::new(SocketAddr::from(([127, 0, 0, 1], 7000)), "localhost");

    let first = state.install_authenticated_target(peer(0), authenticated.clone());
    let again = state.install_authenticated_target(peer(0), authenticated);

    assert!(
        Arc::ptr_eq(&first, &again),
        "authenticating the same endpoint again keeps the registered target"
    );
    fixture
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    fixture
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

/// A restore installs a peer's target only while the peer has none. A peer registered at another
/// endpoint, as one that restarted elsewhere is, keeps that endpoint with its pool and connections,
/// and the restore names the endpoint the peer is reached at.
#[nervix_primitives::test]
async fn a_restore_installs_a_missing_target_and_never_moves_a_registered_one() {
    let fixture = crate::tests::bound_transports_with_options(TransportOptions::default()).await;
    let transport = &fixture.transport_a;
    let state = &transport.inner;
    transport.register_outbound_target(peer(1), endpoint(1));
    let before = state.targets_in_node_order();

    let restored = transport.restore_outbound_target(peer(0), endpoint(0));
    let kept = transport.restore_outbound_target(peer(1), NodeEndpoint::new("localhost", 9001));
    let after = state.targets_in_node_order();

    assert_eq!(restored, endpoint(0), "a missing target is restored");
    assert_eq!(
        kept,
        endpoint(1),
        "a registered target names its own endpoint"
    );
    let restored_target = after
        .get(&peer(0))
        .verified("the restore above installed peer-000's missing target");
    assert_eq!(restored_target.endpoint, endpoint(0));
    let kept_before = before
        .get(&peer(1))
        .verified("peer-001 was registered before the restores");
    let kept_after = after
        .get(&peer(1))
        .verified("a restore never withdraws a registered target");
    assert_eq!(kept_after.endpoint, endpoint(1));
    assert!(
        Arc::ptr_eq(&kept_before.pool, &kept_after.pool),
        "a restore keeps a registered target's pool and connections"
    );
    fixture
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    fixture
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

// This real-network fixture enters the ordinary runtime from external contender threads.
// Production slot ownership has its separately registered Shuttle check.
#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn racing_registrations_each_publish_their_target() {
    let fixture = crate::tests::bound_transports_with_options(TransportOptions::default()).await;
    let barrier =
        nervix_primitives::sync::Arc::new(nervix_primitives::sync::blocking::Barrier::new(3));
    let runtime = nervix_primitives::runtime::Handle::current();
    let mut contenders = Vec::new();
    for index in 0..2 {
        let transport = fixture.transport_a.clone();
        let barrier = barrier.clone();
        let runtime = runtime.clone();
        contenders.push(nervix_primitives::thread::spawn(move || {
            let _entered = runtime.enter();
            barrier.wait();
            transport.register_outbound_target(peer(index), endpoint(index));
        }));
    }
    barrier.wait();
    for contender in contenders {
        contender.join().expect("registration contender finishes");
    }

    let registered = fixture
        .transport_a
        .inner
        .targets_in_node_order()
        .into_keys()
        .collect::<BTreeSet<_>>();
    assert_eq!(
        registered,
        BTreeSet::from([peer(0), peer(1)]),
        "both racing registrations published their target"
    );
    fixture
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    fixture
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}
