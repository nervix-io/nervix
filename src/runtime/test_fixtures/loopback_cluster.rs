//! Clusters and transports on loopback, for tests whose nodes reach each other.
//!
//! Layer: test harness.
//!
//! - **Owns.** Starting a node as a member of a loopback cluster, attaching a runtime to it, and what
//!   two loopback transports know of each other: where to dial, and how large a relay batch may be.
//! - **Depends on.** The cluster's start, the interconnect's transport and the runtime it attaches.
//! - **Must not know.** What a test sends between the nodes, or what it expects of it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::net::SocketAddr;

use super::*;

/// Attaches `runtime` to a cluster of one node on loopback, named `node_id`, the way a starting
/// node attaches to the cluster it joined. The runtime then learns its identity and incarnation
/// from a real transport and cluster handle, and the incarnation that cluster announced is
/// returned for the requests a test builds on the node's behalf.
pub(in crate::runtime) async fn attach_loopback_cluster(
    runtime: &super::Runtime,
    node_id: &ClusterNodeName,
) -> ClusterNodeIncarnation {
    let interconnect = crate::application::test_fixtures::test_interconnect("test", node_id).await;
    attach_loopback_cluster_over(runtime, node_id, interconnect).await
}

/// [`attach_loopback_cluster`] over `interconnect`, a transport bound under the node's name whose
/// test keeps what it receives.
pub(in crate::runtime) async fn attach_loopback_cluster_over(
    runtime: &super::Runtime,
    node_id: &ClusterNodeName,
    interconnect: Transport,
) -> ClusterNodeIncarnation {
    let cluster = start_loopback_member(node_id, &interconnect, None).await;
    let incarnation = cluster.local_incarnation();
    runtime.attach_remote_dispatcher(Arc::new(cluster), interconnect);
    incarnation
}

/// Starts `node_id` as a member of the loopback cluster that the member listening at `seed` belongs
/// to, or of one of its own without a seed. It gossips over `interconnect`, its transport.
pub(in crate::runtime) async fn start_loopback_member(
    node_id: &ClusterNodeName,
    interconnect: &Transport,
    seed: Option<SocketAddr>,
) -> crate::cluster::ClusterHandle {
    // Nothing serves gRPC or the web console in a runtime test. Gossip only announces these
    // addresses, so they name the interconnect listener.
    let interconnect_addr = interconnect.local_addr();
    crate::cluster::start_cluster(crate::cluster::ClusterSettings {
        cluster_id: "test".to_string(),
        node_id: node_id.clone(),
        grpc_listen_addr: interconnect_addr,
        client_advertise_url: crate::application::test_fixtures::test_service_url(
            interconnect_addr,
        ),
        console_advertise_url: crate::application::test_fixtures::test_service_url(
            interconnect_addr,
        ),
        interconnect_advertise_addr: interconnect_addr.into(),
        bootstrap_host: seed.map(|seed| seed.to_string()),
        recovered_members: Default::default(),
        interconnect: interconnect.clone(),
        membership: crate::cluster::MembershipSettings::default(),
        session_notice_capacity: nervix_models::SessionCapabilities::default().notice_capacity(),
        prerequisites: interconnect.local_prerequisites(),
        fault_injection: Default::default(),
    })
    .await
    .expect("a member of a loopback cluster should start")
}

/// Tells the node of `sender` that the committed record of `receiver`'s node takes no relay batch
/// whose body is longer than `relay_batch_bytes`.
pub(in crate::runtime) fn commit_relay_batch_bound(
    sender: &Transport,
    receiver: &Transport,
    relay_batch_bytes: u64,
) {
    let node = receiver.node_id().clone();
    let mut bounds = receiver.local_receive_bounds();
    bounds.relay_batch_bytes =
        std::num::NonZeroU64::new(relay_batch_bytes).expect("a committed bound is not zero");
    let mut record = nervix_arbitrary::Arbitrary::new(&[], nervix_arbitrary::Domain::Vocabulary)
        .node_capability_record();
    record.identity = ClusterNodeIdentity::new(node.clone(), ClusterNodeIncarnation::new(1));
    record.capabilities.receive = bounds;
    sender.publish_peer_capabilities(&BTreeMap::from([(node, record)]));
}

/// Makes each of two loopback transports dial the other, as membership does for the nodes of one
/// cluster.
pub(in crate::runtime) fn connect_transports(first: &Transport, second: &Transport) {
    for (dialing, dialled) in [(first, second), (second, first)] {
        dialing.register_outbound_target(
            dialled.node_id().clone(),
            nervix_models::NodeEndpoint::from(dialled.local_addr()),
        );
    }
}
