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

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use nervix_execution::MemoryClass;
use nervix_models::{ClusterNodeIdentity, ClusterNodeIncarnation, NodeEndpoint};
use nervix_primitives::time::timeout;

use super::*;
use crate::observation::ConnectionDirection;

/// The management connections `transport` serves its peers on, a draining one included.
fn management_connections_from_peers(transport: &Transport) -> usize {
    transport.snapshot().connections[ConnectionDirection::Inbound.index()]
        [PoolClass::Management.index()]
}

/// Cumulative outbound management connections `transport` has established.
fn management_connections_established(transport: &Transport) -> u64 {
    transport.snapshot().counters.connections_established[PoolClass::Management.index()]
}

/// One small relay delivery at `sequence` of a fresh channel, registered with `registrar` and
/// carrying `admission_id`.
fn relay_payload_for(
    registrar: &ClusterNodeName,
    sequence: u64,
    admission_id: u64,
) -> RelayPayload {
    RelayPayload {
        ack_timing: nervix_models::RemoteAckTiming::default(),
        decoded_bytes: 0,
        delivery: RelayDelivery {
            channel_incarnation: [9; 16],
            sequence,
        },
        route: crate::RelayPayloadRoute::Routed(crate::RelayMessagePosition::new([4; 16], 0)),
        domain: DomainName::parse("test").expect("test domain should be valid"),
        relay: RelayName::parse("relay").expect("test relay should be valid"),
        unit: nervix_models::Unit::SINGLE,
        branch: None,
        key: nervix_models::RemoteBranchKey::Unparametrized,
        batch_ipc: Executor::default()
            .try_charge_owned(MemoryClass::Relay, vec![1])
            .expect("the test relay body should fit its budget"),
        metadata: Vec::new(),
        acks: Vec::new(),
        admission: Some(registration(admission_id, registrar)),
    }
}

async fn wait_for_single_inbound_management_connection(transport: &Transport) {
    timeout(Duration::from_secs(5), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if management_connections_from_peers(transport) == 1 {
                break;
            }
            nervix_primitives::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the draining management connection closes once its acknowledgement stream ends");
}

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
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn acknowledgements_owed_across_a_broken_link_reach_the_peer_in_order() {
    use nervix_primitives::sync::CancellationToken;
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

/// When a kept peer briefly leaves live membership and returns while an acknowledgement stream is
/// open on the management connection, that connection rebinds cleanly instead of hanging in drain or
/// retaining the retired relay owner.
#[nervix_primitives::test]
async fn a_management_connection_with_an_open_acknowledgement_stream_drains_when_a_kept_peer_returns()
 {
    let fixture = connected_transports().await;
    let transport_a = fixture.transport_a.clone();
    let transport_b = fixture.transport_b.clone();
    let node_a = fixture.node_a.clone();
    let node_b = fixture.node_b.clone();
    let mut incoming_a = fixture._incoming_a;
    let mut incoming_b = fixture.incoming_b;
    let endpoint_a = NodeEndpoint::new("localhost", transport_a.local_addr().port());
    let targets = BTreeMap::from([(node_a.clone(), endpoint_a)]);
    transport_b.replace_outbound_targets(&targets);

    let receiver_a = ClusterNodeIdentity::new(node_a.clone(), ClusterNodeIncarnation::new(1));
    let probe_identity = receiver_a.clone();
    transport_a
        .register_handler::<ApplicationHealthProbe, _, _>(move |_, _| {
            let identity = probe_identity.clone();
            async move { identity }
        })
        .expect("the receiver registers its health probe");

    let resolution =
        |ack_id| Envelope::Ack(registration(ack_id, &node_a).resolution(RemoteAckOutcome::Ack));
    let (opened, first) = futures_util::future::join(
        transport_b.send(&node_a, resolution(1)),
        timeout(
            Duration::from_secs(10),
            first_arrivals(&mut incoming_a, &[1]),
        ),
    )
    .await;
    opened.expect("the first acknowledgement opens the stream");
    assert_eq!(first.expect("the first acknowledgement arrives"), vec![1]);

    // Peer briefly leaves live membership while kept for health probes.
    let established_before = management_connections_established(&transport_b);
    transport_b.keep_outbound_targets(&targets);
    transport_b.replace_live_nodes(&BTreeSet::from([node_b.clone()]));
    transport_b.replace_outbound_targets(&BTreeMap::new());
    assert_eq!(
        timeout(Duration::from_secs(5), transport_b.probe_health(&node_a))
            .await
            .expect("the retained management connection answers health probes during absence")
            .expect("the health probe succeeds while kept"),
        receiver_a
    );

    // Peer returns to live membership.
    transport_b.keep_outbound_targets(&BTreeMap::new());
    transport_b.replace_live_nodes(&BTreeSet::from([node_a.clone(), node_b.clone()]));
    transport_b.replace_outbound_targets(&targets);

    // A relay delivery, health probe, and subsequent admission-retiring acknowledgement all
    // succeed promptly over the rebound management connection.
    let (sent, received_on_a) = futures_util::future::join(
        timeout(
            Duration::from_secs(5),
            transport_b.send(
                &node_a,
                Envelope::RelayPayload(relay_payload_for(&node_b, 0, 10)),
            ),
        ),
        timeout(Duration::from_secs(5), incoming_a.recv()),
    )
    .await;
    sent.expect("relay send completes without stalling management drain")
        .expect("relay send succeeds");
    let received_on_a = received_on_a
        .expect("relay body arrives on peer A")
        .expect("incoming queue stays open");
    assert_eq!(
        received_on_a
            .relay_admission
            .expect("relay body carries admission")
            .admit(),
        RelayAdmissionDecision::Admitted
    );

    assert_eq!(
        timeout(Duration::from_secs(5), transport_b.probe_health(&node_a))
            .await
            .expect("health probe succeeds promptly after return")
            .expect("health probe answered after return"),
        receiver_a
    );

    // Now node A delivers a relay batch to node B under node B's live relay owner, and node B
    // sends the terminal admission acknowledgement back to node A. That acknowledgement must
    // retire the admission on node B's current relay owner rather than looking in the retired one.
    let (sent_to_b, received_on_b) = futures_util::future::join(
        timeout(
            Duration::from_secs(5),
            transport_a.send(
                &node_b,
                Envelope::RelayPayload(relay_payload_for(&node_a, 0, 20)),
            ),
        ),
        timeout(Duration::from_secs(5), incoming_b.recv()),
    )
    .await;
    sent_to_b
        .expect("relay send from A to B completes")
        .expect("relay send from A to B succeeds");
    let received_on_b = received_on_b
        .expect("relay body arrives on peer B")
        .expect("incoming queue on B stays open");
    assert_eq!(
        received_on_b
            .relay_admission
            .as_ref()
            .expect("relay body carries admission")
            .admit(),
        RelayAdmissionDecision::Admitted
    );
    drop(received_on_b);
    assert_eq!(transport_b.snapshot().relay_attempts, 1);

    let (acked, arrived) = futures_util::future::join(
        timeout(
            Duration::from_secs(5),
            transport_b.send(&node_a, resolution(20)),
        ),
        timeout(
            Duration::from_secs(5),
            first_arrivals(&mut incoming_a, &[20]),
        ),
    )
    .await;
    acked
        .expect("acknowledgement completes promptly after peer return")
        .expect("acknowledgement succeeds");
    assert_eq!(arrived.expect("acknowledgement arrives on A"), vec![20]);
    assert_eq!(
        transport_b.snapshot().relay_attempts,
        0,
        "the rebound management connection retires the live relay owner's admission"
    );
    assert!(
        management_connections_established(&transport_b) > established_before,
        "management slot 0 drained and dialed a replacement connection after the peer returned"
    );
    wait_for_single_inbound_management_connection(&transport_a).await;

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// When a peer rotates its TLS credentials and refuses new streams on the old management
/// connection, an idle acknowledgement stream closes promptly so the old connection drains and
/// subsequent acknowledgements travel on the replacement connection.
#[nervix_primitives::test]
async fn a_management_connection_with_an_open_acknowledgement_stream_drains_when_peer_rotates_credentials()
 {
    let fixture = connected_transports().await;
    let reissued_a = fixture.reissued_tls_a();
    let transport_a = fixture.transport_a.clone();
    let transport_b = fixture.transport_b.clone();
    let node_a = fixture.node_a.clone();
    let mut incoming_a = fixture._incoming_a;
    transport_b.register_outbound_target(
        node_a.clone(),
        NodeEndpoint::new("localhost", transport_a.local_addr().port()),
    );

    let receiver_a = ClusterNodeIdentity::new(node_a.clone(), ClusterNodeIncarnation::new(1));
    let probe_identity = receiver_a.clone();
    transport_a
        .register_handler::<ApplicationHealthProbe, _, _>(move |_, _| {
            let identity = probe_identity.clone();
            async move { identity }
        })
        .expect("the receiver registers its health probe");

    let resolution =
        |ack_id| Envelope::Ack(registration(ack_id, &node_a).resolution(RemoteAckOutcome::Ack));
    let (opened, first) = futures_util::future::join(
        transport_b.send(&node_a, resolution(1)),
        timeout(
            Duration::from_secs(10),
            first_arrivals(&mut incoming_a, &[1]),
        ),
    )
    .await;
    opened.expect("the first acknowledgement opens the stream");
    assert_eq!(first.expect("the first acknowledgement arrives"), vec![1]);

    let established_before = management_connections_established(&transport_b);
    // Peer rotates credentials and stops accepting new streams on the existing connection.
    transport_a
        .replace_tls(reissued_a)
        .await
        .expect("peer credentials rotate");

    // Drive probes until transport_b observes the peer's Refused / GOAWAY on Management slot 0
    // and establishes a replacement management connection.
    timeout(Duration::from_secs(10), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Ok(identity) = transport_b.probe_health(&node_a).await {
                assert_eq!(identity, receiver_a);
                if management_connections_established(&transport_b) > established_before {
                    break;
                }
            }
            nervix_primitives::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("health probe succeeds over the replacement management connection");

    // The old Refused management connection must finish draining its idle acknowledgement stream
    // and close, leaving only the single replacement management connection.
    wait_for_single_inbound_management_connection(&transport_a).await;

    let (second_ack, arrived) = futures_util::future::join(
        timeout(
            Duration::from_secs(5),
            transport_b.send(&node_a, resolution(2)),
        ),
        timeout(
            Duration::from_secs(5),
            first_arrivals(&mut incoming_a, &[2]),
        ),
    )
    .await;
    second_ack
        .expect("second acknowledgement completes on replacement connection")
        .expect("second acknowledgement succeeds");
    assert_eq!(arrived.expect("second acknowledgement arrives"), vec![2]);

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// Unconfirmed acknowledgements queued on a draining management connection are preserved in order
/// and confirmed on the replacement connection once the peer's incoming queue has room again.
#[nervix_primitives::test]
async fn unconfirmed_acknowledgements_cross_the_replacement_connection_in_order_when_management_drains()
 {
    let fixture = connected_transports_with_options(TransportOptions {
        incoming_queue_capacity: 1,
        ..TransportOptions::default()
    })
    .await;
    let reissued_a = fixture.reissued_tls_a();
    let transport_a = fixture.transport_a.clone();
    let transport_b = fixture.transport_b.clone();
    let node_a = fixture.node_a.clone();
    let mut incoming_a = fixture._incoming_a;
    transport_b.register_outbound_target(
        node_a.clone(),
        NodeEndpoint::new("localhost", transport_a.local_addr().port()),
    );

    let receiver_a = ClusterNodeIdentity::new(node_a.clone(), ClusterNodeIncarnation::new(1));
    let probe_identity = receiver_a.clone();
    transport_a
        .register_handler::<ApplicationHealthProbe, _, _>(move |_, _| {
            let identity = probe_identity.clone();
            async move { identity }
        })
        .expect("the receiver registers its health probe");

    let resolution = |ack_id| registration(ack_id, &node_a).resolution(RemoteAckOutcome::Ack);
    let (opened, first) = futures_util::future::join(
        transport_b.send(&node_a, Envelope::Ack(resolution(1))),
        timeout(
            Duration::from_secs(10),
            first_arrivals(&mut incoming_a, &[1]),
        ),
    )
    .await;
    opened.expect("the first acknowledgement opens the stream");
    assert_eq!(first.expect("the first acknowledgement arrives"), vec![1]);

    // Fill node A's one-slot incoming queue so the next acknowledgements stay unconfirmed on the
    // open acknowledgement stream while the management connection drains.
    transport_b
        .send(&node_a, Envelope::Control(ControlEnvelope::Terminate))
        .await
        .expect("control fills peer A's incoming queue");

    let mut pending = Vec::new();
    for ack_id in 2..=4 {
        let under_way = timeout(
            Duration::from_secs(5),
            transport_b.hand_over_acknowledgement(&node_a, resolution(ack_id)),
        )
        .await
        .expect("acknowledgement is handed to the lane")
        .expect("lane stays open");
        pending.push(under_way);
    }

    let established_before = management_connections_established(&transport_b);
    // Rotate node A's credentials and trigger Refused on Management slot 0 via a health probe
    // (which bypasses the full incoming envelope queue).
    transport_a
        .replace_tls(reissued_a)
        .await
        .expect("peer credentials rotate");
    timeout(Duration::from_secs(10), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Ok(identity) = transport_b.probe_health(&node_a).await {
                assert_eq!(identity, receiver_a);
                if management_connections_established(&transport_b) > established_before {
                    break;
                }
            }
            nervix_primitives::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("health probe succeeds over the replacement management connection");

    // The old management connection must drain and close even while acks 2..=4 are unconfirmed.
    wait_for_single_inbound_management_connection(&transport_a).await;

    // Now drain node A's incoming queue: the unconfirmed acknowledgements arrive in order on the
    // replacement management connection and every waiter is confirmed.
    let arrived = timeout(
        Duration::from_secs(10),
        first_arrivals(&mut incoming_a, &[2, 3, 4]),
    )
    .await
    .expect("all unconfirmed acknowledgements arrive after drain");
    assert_eq!(arrived, vec![2, 3, 4]);
    for mut under_way in pending {
        timeout(Duration::from_secs(10), under_way.confirmation())
            .await
            .expect("each unconfirmed acknowledgement is confirmed")
            .expect("each acknowledgement succeeds");
    }

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// Retiring the management slot locally (such as when this node rotates its own credentials)
/// closes an open acknowledgement stream promptly so the slot finishes draining and reconnects.
#[nervix_primitives::test]
async fn a_retired_management_slot_drains_promptly_with_an_open_acknowledgement_stream() {
    let fixture = connected_transports().await;
    let reissued_b = fixture.reissued_tls_b();
    let transport_a = fixture.transport_a.clone();
    let transport_b = fixture.transport_b.clone();
    let node_a = fixture.node_a.clone();
    let mut incoming_a = fixture._incoming_a;
    transport_b.register_outbound_target(
        node_a.clone(),
        NodeEndpoint::new("localhost", transport_a.local_addr().port()),
    );

    let receiver_a = ClusterNodeIdentity::new(node_a.clone(), ClusterNodeIncarnation::new(1));
    let probe_identity = receiver_a.clone();
    transport_a
        .register_handler::<ApplicationHealthProbe, _, _>(move |_, _| {
            let identity = probe_identity.clone();
            async move { identity }
        })
        .expect("the receiver registers its health probe");

    let resolution =
        |ack_id| Envelope::Ack(registration(ack_id, &node_a).resolution(RemoteAckOutcome::Ack));
    let (opened, first) = futures_util::future::join(
        transport_b.send(&node_a, resolution(1)),
        timeout(
            Duration::from_secs(10),
            first_arrivals(&mut incoming_a, &[1]),
        ),
    )
    .await;
    opened.expect("the first acknowledgement opens the stream");
    assert_eq!(first.expect("the first acknowledgement arrives"), vec![1]);

    // Rotate local credentials on transport_b, retiring its outbound management slot.
    transport_b
        .replace_tls(reissued_b)
        .await
        .expect("local credentials rotate");

    assert_eq!(
        timeout(Duration::from_secs(10), transport_b.probe_health(&node_a))
            .await
            .expect("health probe succeeds after local credential rotation")
            .expect("health probe answered"),
        receiver_a
    );
    wait_for_single_inbound_management_connection(&transport_a).await;

    let (second_ack, arrived) = futures_util::future::join(
        timeout(
            Duration::from_secs(5),
            transport_b.send(&node_a, resolution(2)),
        ),
        timeout(
            Duration::from_secs(5),
            first_arrivals(&mut incoming_a, &[2]),
        ),
    )
    .await;
    second_ack
        .expect("acknowledgement succeeds after slot retirement")
        .expect("acknowledgement confirmed");
    assert_eq!(arrived.expect("acknowledgement arrives on A"), vec![2]);

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}
