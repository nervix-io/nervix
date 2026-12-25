//! A member's departure ends every stream opening that still waits for it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "checks stream openings toward a member that leaves")
)]

use std::{collections::BTreeSet, future::Future, time::Duration};

use error_stack::Report;
use futures_util::FutureExt as _;
use nervix_models::{DomainName, WasmProcessorName};
use nervix_primitives::time::timeout;

use super::{ConnectedTransports, SnapshotStreamRequest, bound_transports_with_options};
use crate::{
    DescribeWasmProcessorUnits, DrainExchange, RequestError, TransportOptions,
    backup::FetchCapturedSection,
};

/// Two members without a connection between them, so whatever the first opens to the second waits
/// for one.
async fn unconnected_members() -> ConnectedTransports {
    bound_transports_with_options(TransportOptions::default()).await
}

/// Requires `opening`, a stream the first of `members` opens to the second, to wait while the
/// second is a member and to end once it left.
async fn ends_when_its_member_leaves<T>(
    members: &ConnectedTransports,
    opening: impl Future<Output = Result<T, Report<RequestError>>>,
) {
    let mut opening = Box::pin(opening);
    assert!(
        opening.as_mut().now_or_never().is_none(),
        "an opening waits for its connection while its member lives"
    );
    members
        .transport_a
        .replace_live_nodes(&BTreeSet::from([members.node_a.clone()]));
    let failure = timeout(Duration::from_secs(10), opening)
        .await
        .expect("a member's departure ends the openings that wait for it")
        .err()
        .expect("nothing opens to a member that left");
    assert!(
        matches!(
            failure.current_context(),
            RequestError::TargetLeft { node, .. } if node == &members.node_b
        ),
        "{failure:#}"
    );
}

async fn shut_down(members: ConnectedTransports) {
    let ConnectedTransports {
        transport_a,
        transport_b,
        ..
    } = members;
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// The request asks its receiver to hold it until it has a slot, so its opening waits longest.
#[nervix_primitives::test]
async fn a_backup_sections_opening_ends_when_its_owner_leaves() {
    let members = unconnected_members().await;
    let section = FetchCapturedSection {
        coordination: members
            .transport_a
            .next_coordination_identity()
            .expect("the coordinator should allocate an identity"),
        domain: DomainName::parse("default").expect("the scenario domain should be valid"),
        path: "domains/default/state/section".to_string(),
    };
    ends_when_its_member_leaves(
        &members,
        members.transport_a.request_stream(&members.node_b, section),
    )
    .await;
    shut_down(members).await;
}

/// A replica fetches the copies it was offered through such a request.
#[nervix_primitives::test]
async fn a_snapshot_streams_opening_ends_when_its_owner_leaves() {
    let members = unconnected_members().await;
    ends_when_its_member_leaves(
        &members,
        members
            .transport_a
            .request_stream(&members.node_b, SnapshotStreamRequest),
    )
    .await;
    shut_down(members).await;
}

#[nervix_primitives::test]
async fn a_bidirectional_streams_opening_ends_when_its_peer_leaves() {
    let members = unconnected_members().await;
    ends_when_its_member_leaves(
        &members,
        members
            .transport_a
            .open_duplex_stream(&members.node_b, DrainExchange),
    )
    .await;
    shut_down(members).await;
}

#[nervix_primitives::test]
async fn a_response_streams_opening_ends_when_its_peer_leaves() {
    let members = unconnected_members().await;
    let description = DescribeWasmProcessorUnits {
        domain: DomainName::parse("default").expect("the scenario domain should be valid"),
        processor: WasmProcessorName::parse("counting_guest")
            .expect("the scenario processor should be valid"),
    };
    ends_when_its_member_leaves(
        &members,
        members
            .transport_a
            .request_response_frames(&members.node_b, description),
    )
    .await;
    shut_down(members).await;
}
