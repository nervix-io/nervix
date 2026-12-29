//! A replica and the owner of the state it copies, on two nodes with a real connection.
//!
//! Layer: test harness.
//! Owns: both nodes' loopback transports, whether the replica counts the owner a member, and what
//! the owner's node receives.
//! May depend on: authenticated loopback transports, the runtime's remote dispatcher and runtime
//! test fixtures.
//! Must not know: which copies a test follows, or what a replica has to say about them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeSet, time::Duration};

use meticulous::ResultExt as _;
use nervix_interconnect::{
    ControlEnvelope, DescribeKafkaOffsets, Envelope, IncomingEnvelopes, KafkaOffsetRevision,
    Transport,
};
use nervix_models::ClusterNodeName;
use nervix_primitives::time::timeout;

use crate::{
    application::test_fixtures::{TestCertificateAuthority, test_teardown_ceiling},
    runtime::{
        Runtime,
        test_fixtures::{attach_loopback_cluster_over, named},
    },
};

/// A replica, and the owner of the state it copies on another node, joined by a real connection.
/// The runtime is the replica's, and a test reads what its owner hears.
pub(super) struct ReplicaAndOwner {
    pub(super) runtime: Runtime,
    pub(super) replica: ClusterNodeName,
    pub(super) owner: ClusterNodeName,
    replica_transport: Transport,
    pub(super) owner_transport: Transport,
    /// What the owner's node receives.
    pub(super) received: IncomingEnvelopes,
}

impl ReplicaAndOwner {
    /// Both nodes, each a member to the other. The owner answers every question about a Kafka
    /// position with: this replica holds the newest one.
    pub(super) async fn connected() -> Self {
        Self::with_runtime(Runtime::default()).await
    }

    pub(super) async fn with_runtime(runtime: Runtime) -> Self {
        let authority = TestCertificateAuthority::generate();
        let replica = named::<ClusterNodeName>("node-2");
        let owner = named::<ClusterNodeName>("node-1");
        let (owner_transport, received) = authority.receiving_interconnect("test", &owner).await;
        owner_transport
            .register_handler::<DescribeKafkaOffsets, _, _>(|_context, _request| async {
                Ok(KafkaOffsetRevision::Current)
            })
            .assured("the owner registers its handler once");
        let replica_transport = authority.interconnect("test", &replica).await;
        attach_loopback_cluster_over(&runtime, &replica, replica_transport.clone()).await;
        let nodes = Self {
            runtime,
            replica,
            owner,
            replica_transport,
            owner_transport,
            received,
        };
        nodes.name_the_owner();
        nodes
    }

    /// Takes the owner out of the replica's membership, as a node that answers no more is.
    pub(super) fn drop_the_owner(&self) {
        self.replica_transport
            .replace_live_nodes(&BTreeSet::from([self.replica.clone()]));
    }

    /// Names the owner a member to the replica, at the address it serves.
    pub(super) fn name_the_owner(&self) {
        self.replica_transport
            .register_outbound_target(self.owner.clone(), self.owner_transport.local_addr().into());
        self.replica_transport
            .replace_live_nodes(&BTreeSet::from([self.replica.clone(), self.owner.clone()]));
    }

    /// What the owner's node hears next, or nothing when nothing arrives within `patience`.
    pub(super) async fn owner_hears(&mut self, patience: Duration) -> Option<ControlEnvelope> {
        let received = timeout(patience, self.received.recv()).await.ok()?;
        let envelope = received
            .expect("the owner's transport runs for as long as the test")
            .envelope;
        let Envelope::Control(heard) = envelope else {
            panic!("a replica sends its owner nothing but control messages: {envelope:?}");
        };
        Some(heard)
    }

    pub(super) async fn shut_down(self) {
        self.replica_transport
            .shutdown(test_teardown_ceiling())
            .await;
        self.owner_transport.shutdown(test_teardown_ceiling()).await;
    }
}
