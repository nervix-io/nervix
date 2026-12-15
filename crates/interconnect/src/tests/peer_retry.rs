//! A request or an envelope retried over real connections, and the link to its member.
//!
//! Layer: test harness.
//!
//! - **Owns.** The retry of a request a peer refuses until it registers its handler, the delivery
//!   of an envelope sent until its peer takes it, the end of a retry when its member leaves, and
//!   the link as connections come and go.
//! - **Depends on.** Two bound production transports and their typed requests.
//! - **Must not know.** Gossip, consensus or what a request asks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_models::NodeEndpoint;
use nervix_primitives::time::timeout;

use super::*;
use crate::{RetryEnd, observation::RequestOutcome};

/// How many typed requests `transport` has sent that failed, in any subquota.
fn failed_requests(transport: &Transport) -> u64 {
    let mut failed = 0_u64;
    for count in transport.snapshot().counters.requests[RequestOutcome::Failed.index()] {
        failed = failed
            .checked_add(count)
            .assured("a test sends a bounded number of requests");
    }
    failed
}

#[nervix_primitives::test]
async fn a_request_a_peer_refuses_before_its_handler_is_registered_goes_again_until_answered() {
    let fixture = connected_transports().await;
    let requester = fixture.transport_a.clone();
    let peer = fixture.node_b.clone();
    let retried = nervix_primitives::task::spawn({
        let requester = requester.clone();
        let peer = peer.clone();
        async move {
            requester
                .retry::<ManagementRequest>(&peer)
                .until_answered(|| requester.request(&peer, ManagementRequest))
                .await
        }
    });

    // The peer answers "no handler is registered" until it registers one.
    timeout(Duration::from_secs(30), async {
        while failed_requests(&requester) == 0 {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .assured("the peer refuses the request before its handler is registered");
    fixture
        .transport_b
        .register_handler::<ManagementRequest, _, _>(|_, _| async { ManagementResponse })
        .assured("the handler registers once");

    let answer = timeout(Duration::from_secs(30), retried)
        .await
        .assured("the request sent again is answered within the test's bound")
        .assured("the retrying task does not panic")
        .assured("the peer answers once its handler is registered");
    assert_eq!(answer, ManagementResponse);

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
async fn a_request_to_a_member_that_left_ends_saying_why() {
    let fixture = connected_transports().await;
    let requester = &fixture.transport_a;
    requester.replace_live_nodes(&BTreeSet::from([requester.node_id().clone()]));

    let error = match requester
        .retry::<ManagementRequest>(&fixture.node_b)
        .until_answered(|| requester.request(&fixture.node_b, ManagementRequest))
        .await
    {
        Err(error) => error,
        Ok(_) => panic!("a request to a member that left was answered"),
    };
    assert_eq!(RetryEnd::of(&error), Some(RetryEnd::MemberLeft));
    assert!(matches!(
        error.current_context(),
        RequestError::TargetLeft { .. }
    ));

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
async fn an_envelope_its_peer_takes_is_delivered_on_its_first_send() {
    let mut fixture = connected_transports().await;
    let sender = fixture.transport_a.clone();
    let peer = fixture.node_b.clone();
    let envelope = Envelope::Ack(registration(7, &peer).resolution(RemoteAckOutcome::Ack));

    timeout(
        Duration::from_secs(30),
        sender
            .retry_envelope(&peer, &envelope)
            .until_delivered(|| sender.send(&peer, envelope.clone())),
    )
    .await
    .assured("the peer takes the envelope within the test's bound")
    .assured("an envelope its peer takes is delivered");
    let received = timeout(Duration::from_secs(10), fixture.incoming_b.recv())
        .await
        .assured("the peer hands the envelope to its application")
        .assured("the peer's incoming queue stays open");
    let Envelope::Ack(ack) = received.envelope else {
        panic!("the peer received another envelope than the acknowledgement");
    };
    assert_eq!(ack.registration.ack_id, 7);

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
async fn an_envelope_to_a_member_that_left_ends_unsent_saying_why() {
    let mut fixture = connected_transports().await;
    let sender = fixture.transport_a.clone();
    sender.replace_live_nodes(&BTreeSet::from([sender.node_id().clone()]));
    let peer = fixture.node_b.clone();
    let envelope = Envelope::Control(ControlEnvelope::Terminate);

    let ended = timeout(
        Duration::from_secs(30),
        sender
            .retry_envelope(&peer, &envelope)
            .until_delivered(|| sender.send(&peer, envelope.clone())),
    )
    .await
    .assured("the member's departure ends the sends within the test's bound")
    .expect_err("an envelope to a member that left is not delivered");
    assert_eq!(ended.end, RetryEnd::MemberLeft);
    assert!(
        ended.failure.is_none(),
        "the sends ended before any send failed: {ended:?}"
    );
    assert!(
        fixture.incoming_b.try_recv().is_err(),
        "an envelope to a member that left is never sent"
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

#[nervix_primitives::test]
async fn a_link_becomes_usable_with_its_connection_and_stops_when_its_target_is_withdrawn() {
    let fixture = bound_transports_with_options(TransportOptions::default()).await;
    let requester = &fixture.transport_a;
    let mut link = requester.link(&fixture.node_b);
    assert!(
        !link.current().is_usable(PoolClass::Management),
        "a member without a target has no usable link"
    );

    requester.register_outbound_target(
        fixture.node_b.clone(),
        NodeEndpoint::new("localhost", fixture.transport_b.local_addr().port()),
    );
    let usable = timeout(Duration::from_secs(30), link.usable(PoolClass::Management))
        .await
        .assured("the management connection is established within the test's bound");
    assert!(usable);
    assert!(
        timeout(Duration::from_secs(30), link.usable(PoolClass::Bulk))
            .await
            .assured("a bulk connection is dialled for a waiter of its class")
    );

    requester.replace_live_nodes(&BTreeSet::from([requester.node_id().clone()]));
    let withdrawn = timeout(Duration::from_secs(30), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if !link.current().is_usable(PoolClass::Management) {
                return;
            }
            assert!(
                link.changed().await,
                "the transport keeps publishing the link"
            );
        }
    })
    .await;
    assert!(
        withdrawn.is_ok(),
        "a withdrawn target leaves its member without a usable link"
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
