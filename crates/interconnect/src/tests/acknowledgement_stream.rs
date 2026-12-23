//! Relay acknowledgements carried on their stream over real connections, across a broken link.
//!
//! Layer: test harness.
//!
//! - **Owns.** The order and the delivery of acknowledgements a node owes a peer when the
//!   connection under their stream breaks while some are on their way.
//! - **Depends on.** Two bound production transports and the test transport's armed link break.
//! - **Must not know.** What an acknowledgement resolves, or the runtime that owes it.

// The test transport's armed link break exists in the testing build alone.
#![cfg(feature = "testing")]
#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_models::NodeEndpoint;
use nervix_primitives::{sync::CancellationToken, time::timeout};

use super::*;

/// The acknowledgement numbers `incoming` takes until it has taken each of `owed`, in the order
/// each first arrived.
async fn first_arrivals(incoming: &mut mpsc::Receiver<ReceivedEnvelope>, owed: &[u64]) -> Vec<u64> {
    let mut arrived = Vec::new();
    while !owed.iter().all(|ack_id| arrived.contains(ack_id)) {
        nervix_primitives::task::consume_budget().await;
        let received = incoming
            .recv()
            .await
            .expect("the receiving application's queue stays open");
        let Envelope::Ack(ack) = received.envelope else {
            continue;
        };
        if !arrived.contains(&ack.registration.ack_id) {
            arrived.push(ack.registration.ack_id);
        }
    }
    arrived
}

/// The link under a node's acknowledgement stream breaks as the next acknowledgement is written.
/// That acknowledgement goes again once a connection to the peer returns, and those owed after
/// it follow it there in order: the peer takes each, the first arrival of each in the order they
/// were owed, and every sender learns that its acknowledgement was taken.
#[nervix_primitives::test]
async fn acknowledgements_owed_across_a_broken_link_reach_the_peer_in_order() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        _incoming_a: mut incoming_a,
        ..
    } = connected_transports().await;
    transport_b.register_outbound_target(
        node_a.clone(),
        NodeEndpoint::new("localhost", transport_a.local_addr().port()),
    );
    let resolution =
        |ack_id| Envelope::Ack(registration(ack_id, &node_a).resolution(RemoteAckOutcome::Ack));

    // The first acknowledgement opens the stream.
    let opened = transport_b.send(&node_a, resolution(1));
    let (opened, first) = futures_util::future::join(
        opened,
        timeout(
            Duration::from_secs(10),
            first_arrivals(&mut incoming_a, &[1]),
        ),
    )
    .await;
    opened.expect("the first acknowledgement is taken");
    assert_eq!(first.expect("the first acknowledgement arrives"), vec![1]);

    let broken = CancellationToken::new();
    transport_b.break_link_on_next_acknowledgement_for_test(node_a.clone(), broken.clone());
    let mut sends = Vec::new();
    for ack_id in 2..=4 {
        let sender = transport_b.clone();
        let peer = node_a.clone();
        let envelope = resolution(ack_id);
        sends.push(nervix_primitives::task::spawn(async move {
            sender.send(&peer, envelope).await
        }));
        // Each acknowledgement is owed before the next one is.
        nervix_primitives::time::sleep(Duration::from_millis(20)).await;
    }
    timeout(Duration::from_secs(10), broken.cancelled())
        .await
        .expect("the link breaks under the next acknowledgement");

    let arrived = timeout(
        Duration::from_secs(30),
        first_arrivals(&mut incoming_a, &[2, 3, 4]),
    )
    .await
    .expect("every acknowledgement owed across the broken link arrives");
    assert_eq!(
        arrived,
        vec![2, 3, 4],
        "the acknowledgements owed across the broken link first arrive in the order they were owed"
    );
    for send in sends {
        timeout(Duration::from_secs(30), send)
            .await
            .expect("every send learns the outcome of its acknowledgement")
            .expect("the send task completes")
            .expect("every acknowledgement is taken once the link returns");
    }

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}
