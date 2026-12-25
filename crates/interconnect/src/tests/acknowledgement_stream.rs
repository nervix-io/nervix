//! Relay acknowledgements carried on their stream over real connections: across a broken link, and
//! to a peer that takes nothing for a while.
//!
//! Layer: test harness.
//!
//! - **Owns.** The order and the delivery of acknowledgements a node owes a peer when the
//!   connection under their stream breaks while some are on their way, and how many a node hands
//!   to the stream of a peer that takes none.
//! - **Depends on.** Two bound production transports and the test transport's armed link break.
//! - **Must not know.** What an acknowledgement resolves, or the runtime that owes it.

// The test transport's armed link break exists in the testing build alone.
#![cfg(feature = "testing")]
#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_execution::MemoryClass;
use nervix_models::NodeEndpoint;
use nervix_primitives::{sync::CancellationToken, time::timeout};

use super::*;

/// The acknowledgement numbers `incoming` takes until it has taken each of `owed`, in the order
/// each first arrived.
async fn first_arrivals(incoming: &mut IncomingEnvelopes, owed: &[u64]) -> Vec<u64> {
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

/// How many acknowledgements the node owes in the tests of a peer that takes nothing: several times
/// what the peer's stream window and its application's queue hold together.
const OWED: u64 = 16_384;

/// The acknowledgements handed to a peer's stream until the stream took no more of them, each with
/// its number, the oldest first.
async fn hand_over_until_held_back(
    sender: &Transport,
    peer: &ClusterNodeName,
) -> Vec<(u64, AcknowledgementUnderWay)> {
    let mut handed = Vec::new();
    for ack_id in 0..OWED {
        nervix_primitives::task::consume_budget().await;
        let handing = sender.hand_over_acknowledgement(
            peer,
            registration(ack_id, peer).resolution(RemoteAckOutcome::Ack),
        );
        let Ok(under_way) = timeout(Duration::from_secs(1), handing).await else {
            return handed;
        };
        handed.push((ack_id, under_way.expect("the stream takes it")));
    }
    handed
}

/// A peer whose application takes nothing holds back what is owed to it: its stream takes as many
/// acknowledgements as its window and the peer's queue have room for, and the others stay with
/// whoever owes them. So they fill no memory every other message of this node waits for. Once the
/// peer takes them again, each handed over arrives once, in order, also one whose confirmation
/// nobody waits for, and each is confirmed no later than the ones handed over after it.
#[nervix_primitives::test]
async fn a_peer_that_takes_nothing_holds_back_the_acknowledgements_owed_to_it() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        executor_b,
        _incoming_a: mut incoming_a,
        ..
    } = connected_transports().await;
    transport_b.register_outbound_target(
        node_a.clone(),
        NodeEndpoint::new("localhost", transport_a.local_addr().port()),
    );

    let idle = executor_b.memory(MemoryClass::Management).reserved_bytes;
    let mut handed = hand_over_until_held_back(&transport_b, &node_a).await;
    let accepted = u64::try_from(handed.len()).expect("a count fits u64");
    assert!(
        accepted < OWED,
        "a peer that takes nothing holds back what is owed to it"
    );
    let held = executor_b.memory(MemoryClass::Management).reserved_bytes - idle;
    let window = u64::from(TransportOptions::default().initial_stream_window_bytes);
    let queue = u64::try_from(TransportOptions::default().incoming_queue_capacity)
        .expect("a queue's capacity fits u64");
    let frame = held / accepted;
    assert!(
        held <= window + (queue + 8) * frame,
        "{accepted} acknowledgements under way hold {held} bytes, more than the window of \
         {window} bytes and a queue of {queue} frames of {frame} bytes take"
    );

    // Nobody waits for the first one any more. The stream carries it all the same.
    drop(handed.remove(0));
    let mut arrived = Vec::new();
    for _ in 0..accepted {
        nervix_primitives::task::consume_budget().await;
        let received = timeout(Duration::from_secs(30), incoming_a.recv())
            .await
            .expect("every acknowledgement handed over arrives")
            .expect("the receiving application's queue stays open");
        let Envelope::Ack(ack) = received.envelope else {
            panic!("only acknowledgements are owed");
        };
        arrived.push(ack.registration.ack_id);
    }
    assert_eq!(arrived, (0..accepted).collect::<Vec<_>>());

    let (_, mut newest) = handed.pop().expect("several were handed over");
    timeout(Duration::from_secs(30), newest.confirmation())
        .await
        .expect("the newest one is confirmed")
        .expect("the peer took it");
    for (ack_id, mut under_way) in handed {
        nervix_primitives::task::consume_budget().await;
        // Read outside the task's cooperative budget, without which a confirmation that has
        // arrived reads as not there.
        let confirmed = nervix_primitives::task::unconstrained(under_way.confirmation())
            .now_or_never()
            .unwrap_or_else(|| panic!("{ack_id} is confirmed before the ones after it"));
        confirmed.expect("the peer took it");
    }

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}
