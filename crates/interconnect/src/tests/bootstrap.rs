//! Opening the first connection to a peer, and the peers a bootstrap refuses.
//!
//! Layer: test harness.
//!
//! - **Owns.** The refusal of a node of another cluster, at an endpoint nobody recorded, at one
//!   recorded for another member and at one recorded for that node, the setup deadline of a peer
//!   that never completes TLS, and the refusal of a bootstrap after shutdown.
//! - **Depends on.** Bound production transports and their test certificates.
//! - **Must not know.** Gossip, consensus or how a node learned an endpoint.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

#[nervix_primitives::test]
async fn bootstrap_rejects_a_certificate_from_another_cluster() {
    let authority = TestCertificateAuthority::new();
    let node_a = ClusterNodeName::parse("node-a").expect("test node name should be valid");
    let node_b = ClusterNodeName::parse("node-b").expect("test node name should be valid");
    let (transport_a, _incoming_a) = Transport::bind(
        "127.0.0.1:0".parse().expect("test address should be valid"),
        localhost_identity("cluster-a", node_a.clone()),
        authority.issue("cluster-a", &node_a),
        TransportOptions::default(),
        Executor::default(),
        test_resolver().await,
    )
    .await
    .expect("first test transport should bind");
    let (transport_b, _incoming_b) = Transport::bind(
        "127.0.0.1:0".parse().expect("test address should be valid"),
        localhost_identity("cluster-b", node_b.clone()),
        authority.issue("cluster-b", &node_b),
        TransportOptions::default(),
        Executor::default(),
        test_resolver().await,
    )
    .await
    .expect("second test transport should bind");

    let error = transport_a
        .bootstrap_target(
            PeerTarget::new(transport_b.local_addr(), "localhost"),
            BootstrapExpectation::AnyMember,
        )
        .await
        .expect_err("a peer certificate from another cluster must be rejected");
    let TransportError::IncompatiblePeer { peer, mismatch } = error.current_context() else {
        panic!("another cluster is a cluster-identity mismatch: {error:?}");
    };
    assert_eq!(peer, &node_b);
    assert_eq!(
        mismatch,
        &PrerequisiteMismatch::ClusterIdentity {
            local: "cluster-a".to_string(),
            peer: "cluster-b".to_string(),
        }
    );
    assert_eq!(
        *transport_a.join_progress().borrow(),
        JoinProgress::Refused(JoinRefusal {
            peer: node_b.clone(),
            mismatch: mismatch.clone(),
        }),
        "a bootstrap exchange that ends in a refusal ends the join"
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn a_recorded_endpoint_another_clusters_node_answers_is_a_stale_route() {
    let authority = TestCertificateAuthority::new();
    let node_a = ClusterNodeName::parse("node-a").expect("test node name should be valid");
    let recorded = ClusterNodeName::parse("node-b").expect("test node name should be valid");
    let stranger = ClusterNodeName::parse("node-x").expect("test node name should be valid");
    let (transport_a, _incoming_a) = Transport::bind(
        "127.0.0.1:0".parse().expect("test address should be valid"),
        localhost_identity("cluster-a", node_a.clone()),
        authority.issue("cluster-a", &node_a),
        TransportOptions::default(),
        Executor::default(),
        test_resolver().await,
    )
    .await
    .expect("first test transport should bind");
    let (transport_x, _incoming_x) = Transport::bind(
        "127.0.0.1:0".parse().expect("test address should be valid"),
        localhost_identity("cluster-b", stranger.clone()),
        authority.issue("cluster-b", &stranger),
        TransportOptions::default(),
        Executor::default(),
        test_resolver().await,
    )
    .await
    .expect("the other cluster's transport should bind");
    let endpoint = PeerTarget::new(transport_x.local_addr(), "localhost");

    let error = transport_a
        .bootstrap_target(
            endpoint.clone(),
            BootstrapExpectation::RecordedMember(recorded.clone()),
        )
        .await
        .expect_err("another cluster's node never answers for a recorded member");

    let TransportError::StaleRoute {
        endpoint: stale,
        member,
    } = error.current_context()
    else {
        panic!("another cluster's node at a recorded endpoint is a stale route: {error:?}");
    };
    assert_eq!(stale, &endpoint.endpoint());
    assert_eq!(member, &recorded);
    let mut answered_by = None;
    for frame in error.frames() {
        if let Some(TransportError::IncompatiblePeer { peer, .. }) =
            frame.downcast_ref::<TransportError>()
        {
            answered_by = Some(peer.clone());
        }
    }
    assert_eq!(
        answered_by,
        Some(stranger),
        "the stale route keeps the node that answered beneath it: {error:?}"
    );
    assert_eq!(
        *transport_a.join_progress().borrow(),
        JoinProgress::Joining,
        "a stale route refuses no one, so the join goes on"
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_x.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn a_recorded_member_that_moved_to_another_cluster_is_a_cluster_identity_refusal() {
    let authority = TestCertificateAuthority::new();
    let node_a = ClusterNodeName::parse("node-a").expect("test node name should be valid");
    let recorded = ClusterNodeName::parse("node-b").expect("test node name should be valid");
    let (transport_a, _incoming_a) = Transport::bind(
        "127.0.0.1:0".parse().expect("test address should be valid"),
        localhost_identity("cluster-a", node_a.clone()),
        authority.issue("cluster-a", &node_a),
        TransportOptions::default(),
        Executor::default(),
        test_resolver().await,
    )
    .await
    .expect("first test transport should bind");
    let (transport_b, _incoming_b) = Transport::bind(
        "127.0.0.1:0".parse().expect("test address should be valid"),
        localhost_identity("cluster-b", recorded.clone()),
        authority.issue("cluster-b", &recorded),
        TransportOptions::default(),
        Executor::default(),
        test_resolver().await,
    )
    .await
    .expect("second test transport should bind");

    let error = transport_a
        .bootstrap_target(
            PeerTarget::new(transport_b.local_addr(), "localhost"),
            BootstrapExpectation::RecordedMember(recorded.clone()),
        )
        .await
        .expect_err("the recorded member's certificate names another cluster");

    let mismatch = PrerequisiteMismatch::ClusterIdentity {
        local: "cluster-a".to_string(),
        peer: "cluster-b".to_string(),
    };
    let TransportError::IncompatiblePeer {
        peer,
        mismatch: seen,
    } = error.current_context()
    else {
        panic!("the recorded member of another cluster is a cluster-identity mismatch: {error:?}");
    };
    assert_eq!(peer, &recorded);
    assert_eq!(seen, &mismatch);
    assert_eq!(
        *transport_a.join_progress().borrow(),
        JoinProgress::Refused(JoinRefusal {
            peer: recorded,
            mismatch,
        }),
        "the node the endpoint was recorded for names another cluster, so this node is refused"
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn bootstrap_times_out_when_a_tcp_peer_never_completes_tls() {
    let authority = TestCertificateAuthority::new();
    let node_a = ClusterNodeName::parse("node-a").expect("test node name should be valid");
    let options = TransportOptions {
        connection_setup_timeout: Duration::from_millis(100),
        ..TransportOptions::default()
    };
    let (transport_a, _incoming_a) = Transport::bind(
        "127.0.0.1:0".parse().expect("test address should be valid"),
        localhost_identity("test-cluster", node_a.clone()),
        authority.issue("test-cluster", &node_a),
        options,
        Executor::default(),
        test_resolver().await,
    )
    .await
    .expect("test transport should bind");
    let listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("unresponsive TCP peer should bind");
    let error = timeout(
        Duration::from_secs(2),
        transport_a.bootstrap_target(
            PeerTarget::new(
                listener
                    .local_addr()
                    .expect("test peer should have an address"),
                "localhost",
            ),
            BootstrapExpectation::AnyMember,
        ),
    )
    .await
    .expect("bootstrap must honor its setup deadline")
    .expect_err("an unresponsive TLS peer must fail");
    assert!(matches!(
        error.current_context(),
        TransportError::ConnectionSetupTimeout { timeout, .. }
            if *timeout == Duration::from_millis(100)
    ));

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn shutdown_refuses_bootstrap_before_opening_a_connection() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        ..
    } = bound_transports_with_options(TransportOptions::default()).await;
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    let error = transport_a
        .bootstrap_target(
            PeerTarget::new(transport_b.local_addr(), "localhost"),
            BootstrapExpectation::AnyMember,
        )
        .await
        .expect_err("shutdown must fence new bootstrap attempts");
    assert!(matches!(
        error.current_context(),
        TransportError::ShuttingDown
    ));
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}
