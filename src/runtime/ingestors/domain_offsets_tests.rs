//! A unit's domain offsets, from the node that may originate them to the commits of a unit that
//! keeps running.
//!
//! Layer: test harness.
//!
//! - **Owns.** The checks that only the node originating a unit's offsets starts it, that its
//!   connector reads and commits them through its host handle, that a registration for the next
//!   change of its partitions completes only once a revision the node installs changes them, and
//!   that a rebind hands exactly the unit that runs on them its next originator.
//! - **Depends on.** The production composition path, the replicated offset state, a loopback
//!   cluster of one node, the composing-node fixture and the scripted connector.
//! - **Must not know.** Broker drivers, relays, or how a schedule places a unit.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::pin::pin;

use futures_util::FutureExt as _;
use nervix_connector::{DomainOffsetError, DomainOffsetPosition, DomainOffsetStart, DomainOffsets};
use nervix_connector_fake::{FakeIngestor, FakeKafkaTopic, IngestorObservations};
use nervix_models::ConnectorKind;
use nervix_primitives::sync::blocking::Mutex;

use super::super::{
    super::*,
    IngestorConnectorStartError, IngestorStartError,
    composition::BrokerLoop,
    composition_fixture::{ComposingNode, FakeStartPlan, LOCAL_NODE, OFFSET_TOPIC},
    connector::IngestorStart,
};

type Plan = FakeStartPlan<FakeKafkaTopic, BrokerLoop>;

/// A start plan whose scripted connector reads nothing.
fn plan() -> Plan {
    Plan::opening(FakeIngestor::empty(Arc::new(Mutex::new(
        IngestorObservations::default(),
    ))))
}

/// The next offset of partition 0 of the topic the unit reads.
fn next_offset(offset: i64) -> DomainOffsetPosition {
    DomainOffsetPosition {
        topic: OFFSET_TOPIC.to_owned(),
        partition: 0,
        offset,
    }
}

/// The domain offsets the connector of the unit composed as `start` reaches.
fn reached(start: &IngestorStart) -> DomainOffsets {
    start
        .connector_host
        .handle()
        .domain_offsets()
        .assured("the unit's plan keeps its positions in its domain")
}

/// Starts the fixture's unit on offsets the schedule has `originating` originate, which the node
/// refuses before the unit's connector opens.
async fn refused_on(node: &ComposingNode, originating: Option<&str>) {
    let plan = plan().keeping_offsets_on(originating.map(named));
    let composed = node.runtime.compose_ingestor(plan, node.ingestor()).await;
    let Err(report) = composed else {
        panic!("a node that does not originate the offsets started their unit");
    };
    assert!(matches!(
        report.current_context(),
        IngestorStartError::Initialize { .. }
    ));
    // The refusal names the connector the unit's statement declares.
    assert!(matches!(
        report.downcast_ref(),
        Some(IngestorConnectorStartError::DomainOffsetsNotAuthoritative {
            connector: ConnectorKind::ZeroMq
        })
    ));
}

#[nervix_primitives::test]
async fn only_the_node_that_originates_its_domain_offsets_starts_a_unit() {
    let node = ComposingNode::resolving().await;
    let offsets = node.offsets();

    // A node that joined no cluster is nobody's primary.
    offsets
        .bind(LOCAL_NODE, "node-2")
        .assured("the node is bound as the primary");
    refused_on(&node, Some(LOCAL_NODE)).await;

    let local = named::<ClusterNodeName>(LOCAL_NODE);
    attach_loopback_cluster(&node.runtime, &local).await;
    refused_on(&node, None).await;
    refused_on(&node, Some("node-2")).await;

    // The unit's plan names this node before its offsets are bound here as the primary's.
    assert!(offsets.bind("node-2", LOCAL_NODE).is_none());
    refused_on(&node, Some(LOCAL_NODE)).await;

    offsets
        .bind(LOCAL_NODE, "node-2")
        .assured("the node is bound as the primary");
    let start = node.compose(plan().keeping_offsets_on(Some(local))).await;
    assert!(start.domain_offsets.is_some());
    reached(&start)
        .commit(next_offset(1))
        .await
        .assured("the unit commits the offsets its node originates");
    assert_eq!(offsets.recorded(), Some(1));
}

#[nervix_primitives::test]
async fn a_units_connector_reads_and_commits_its_domain_offsets_through_its_handle() {
    let node = ComposingNode::resolving().await;
    let originator = node
        .offsets()
        .bind(LOCAL_NODE, "node-2")
        .assured("the node is bound as the primary");
    let start = node.compose(plan().committing_through(originator)).await;
    let offsets = reached(&start);
    let generation = offsets
        .generation()
        .assured("the fixture's domain is installed");

    offsets
        .commit(next_offset(41))
        .await
        .assured("the unit commits the offsets its node originates");
    let initialization = offsets
        .initialization(&[0, 1])
        .await
        .assured("a domain that resumes reads what it recorded");
    assert_eq!(initialization.generation, generation);
    // The cluster has committed no partitions for an ingestor whose domain has no execution.
    assert!(initialization.assignment.is_none());
    let DomainOffsetStart::Resume {
        positions,
        missing_partition_timestamp,
    } = initialization.start
    else {
        panic!("a domain that no start placed at a timestamp resumes");
    };
    assert_eq!(positions, [next_offset(41)]);
    assert_eq!(missing_partition_timestamp, None);

    let other_generation = generation
        .checked_add(1)
        .assured("the fixture's domain started once");
    let refused = offsets
        .reset(other_generation, vec![next_offset(0)])
        .await
        .err()
        .assured("a start of another generation replaces nothing");
    assert_eq!(
        *refused.current_context(),
        DomainOffsetError::Reset {
            connector: ConnectorKind::ZeroMq
        }
    );
    assert_eq!(node.offsets().recorded(), Some(41));
}

#[nervix_primitives::test]
async fn a_unit_that_keeps_no_positions_in_its_domain_reaches_no_domain_offsets() {
    let node = ComposingNode::resolving().await;
    let start = node.compose(plan()).await;
    assert!(start.domain_offsets.is_none());
    assert!(start.connector_host.handle().domain_offsets().is_err());
}

#[nervix_primitives::test]
async fn a_rebind_hands_the_unit_that_runs_on_the_offsets_its_next_originator() {
    let node = ComposingNode::resolving().await;
    let bound = node.offsets();
    let originator = bound
        .bind(LOCAL_NODE, "node-2")
        .assured("the node is bound as the primary");
    let start = node.compose(plan().committing_through(originator)).await;
    let offsets = reached(&start);
    node.run(&start);
    for (offset, replica) in [(1, "node-3"), (2, "node-2"), (3, "node-3")] {
        bound
            .bind(LOCAL_NODE, replica)
            .assured("the node stays the primary");
        offsets
            .commit(next_offset(offset))
            .await
            .assured("a rebind that keeps the unit running refuses none of its commits");
        assert_eq!(bound.recorded(), Some(offset));
    }

    // A rebind finds no unit once the schedule stopped it, so what it still commits is refused.
    node.stop();
    bound
        .bind(LOCAL_NODE, "node-2")
        .assured("the node stays the primary");
    let refused = offsets
        .commit(next_offset(4))
        .await
        .err()
        .assured("the binding supersedes the originator the stopped unit held");
    assert_eq!(
        *refused.current_context(),
        DomainOffsetError::Commit {
            connector: ConnectorKind::ZeroMq
        }
    );
    assert_eq!(bound.recorded(), Some(3));
}

/// The partitions the cluster committed for the fixture's ingestor: two, observed at `epoch`.
fn committed_partitions(epoch: u64) -> nervix_models::PartitionTopology {
    let mut topology = nervix_models::PartitionTopology::default();
    topology.sources.insert(
        named("source"),
        nervix_models::SourcePartitionObservation {
            configuration: nervix_models::PartitionSourceFingerprint::from_digest([1; 32]),
            partitions: Some(two_partitions()),
            epoch,
        },
    );
    topology
}

fn two_partitions() -> nervix_models::ExternalPartitionSet {
    nervix_models::ExternalPartitionSet::Partitioned(
        std::num::NonZeroU32::new(2).assured("two is positive"),
    )
}

/// A unit's registration for the next change of its partitions, taken before it reads them, looks
/// again at every revision the node installs for its domain, and completes only for one that
/// changes what the unit read. A revision that commits nothing for the unit changes nothing, and
/// neither does one that commits the partitions but holds the unit back; the unit then reads the
/// partitions the revision that lifts the hold commits.
#[nervix_primitives::test]
async fn a_units_registration_completes_only_once_an_installed_revision_changes_its_partitions() {
    let node = ComposingNode::resolving().await;
    let originator = node
        .offsets()
        .bind(LOCAL_NODE, "node-2")
        .assured("the node is bound as the primary");
    let start = node.compose(plan().committing_through(originator)).await;
    let offsets = reached(&start);

    let registration = offsets.assignment_change();
    let read = offsets
        .initialization(&[0, 1])
        .await
        .assured("a domain that resumes reads what it recorded");
    assert!(read.assignment.is_none());
    let mut arrival = pin!(registration.arrived());

    install_test_domain_revision(
        &node.runtime,
        &node.domain,
        test_topology_revision(&node.domain, nervix_models::PartitionTopology::default()),
        DomainRoutingSnapshot::default(),
    );
    assert!(
        arrival.as_mut().now_or_never().is_none(),
        "a revision that commits no partitions for the unit leaves it waiting"
    );

    let mut held_back = committed_partitions(2);
    held_back.suspended.insert(named("source"));
    install_test_domain_revision(
        &node.runtime,
        &node.domain,
        test_topology_revision(&node.domain, held_back),
        DomainRoutingSnapshot::default(),
    );
    assert!(
        arrival.as_mut().now_or_never().is_none(),
        "a revision that commits the partitions but holds the unit back leaves it waiting"
    );

    install_test_domain_revision(
        &node.runtime,
        &node.domain,
        test_topology_revision(&node.domain, committed_partitions(3)),
        DomainRoutingSnapshot::default(),
    );
    arrival.await;
    let read = offsets
        .initialization(&[0, 1])
        .await
        .assured("a domain that resumes reads what it recorded");
    assert_eq!(
        read.assignment,
        Some(nervix_models::ExternalPartitionAssignment {
            partitions: two_partitions(),
            readers: std::num::NonZeroU64::MIN,
            epoch: 3,
        })
    );
}
