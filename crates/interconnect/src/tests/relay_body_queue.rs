//! Relay bodies a receiver reads while its application's incoming queue is full.
//!
//! Layer: test harness.
//!
//! - **Owns.** Assertions that a received relay body waits for a place in the receiver's full
//!   application queue rather than being refused, that its sender's cancellation or reset ends that
//!   wait without delivering the body, and that only a queue the application closed refuses it.
//! - **Depends on.** The authenticated interconnect test fixture and the relay admission status the
//!   receiver answers.
//! - **Must not know.** What a relay payload carries or what the runtime does with it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

/// One small relay delivery at `sequence` of a fresh channel, registered with `registrar`.
fn relay_payload(registrar: &ClusterNodeName, sequence: u64) -> RelayPayload {
    RelayPayload {
        ack_timing: nervix_models::RemoteAckTiming::default(),
        decoded_bytes: 0,
        delivery: RelayDelivery {
            channel_incarnation: [7; 16],
            sequence,
        },
        route: crate::RelayPayloadRoute::Routed(crate::RelayMessagePosition::new([3; 16], 0)),
        domain: DomainName::parse("test").expect("test domain should be valid"),
        relay: RelayName::parse("relay").expect("test relay should be valid"),
        unit: nervix_models::Unit::SINGLE,
        branch: None,
        key: nervix_models::RemoteBranchKey::Unparametrized,
        batch_ipc: Executor::default()
            .try_charge_owned(nervix_execution::DataKind::Transfer, vec![1])
            .expect("the test relay body should fit its budget"),
        metadata: Vec::new(),
        acks: Vec::new(),
        admission: Some(registration(1, registrar)),
    }
}

/// Transports whose receiver keeps one place in its application queue, with that place taken by a
/// control the test has not read yet.
async fn transports_with_a_full_application_queue() -> ConnectedTransports {
    let options = TransportOptions {
        incoming_queue_capacity: 1,
        ..TransportOptions::default()
    };
    let transports = connected_transports_with_options(options).await;
    transports
        .transport_a
        .send(
            &transports.node_b,
            Envelope::Control(ControlEnvelope::Terminate),
        )
        .await
        .expect("the control fills the peer's application queue");
    transports
}

/// Read the control that filled the application queue.
async fn take_the_queued_control(incoming: &mut IncomingEnvelopes) {
    let received = timeout(Duration::from_secs(2), incoming.recv())
        .await
        .expect("the queued control should reach the application")
        .expect("the peer's incoming queue should remain open");
    assert!(matches!(
        received.envelope,
        Envelope::Control(ControlEnvelope::Terminate)
    ));
}

/// A relay body that finds the receiver's application queue full waits for a place in it instead
/// of being refused: the receiver keeps it unrefused, its send succeeds once the application takes
/// what filled the queue, and the application then admits it.
#[nervix_primitives::test]
async fn a_relay_body_waits_for_room_in_the_peers_full_application_queue() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        mut incoming_b,
        ..
    } = transports_with_a_full_application_queue().await;
    let payload = relay_payload(&node_a, 0);
    let delivery = payload.delivery;
    let timing = payload.ack_timing;
    let sender = transport_a.clone();
    let target = node_b.clone();
    let sending = nervix_primitives::task::spawn(async move {
        sender.send(&target, Envelope::RelayPayload(payload)).await
    });
    nervix_primitives::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !sending.is_finished(),
        "a relay body must wait while the peer's application queue is full, not be refused"
    );
    assert_eq!(
        transport_a
            .relay_admission_status(&node_b, delivery, timing)
            .await
            .expect("the receiver answers the delivery's status"),
        RelayAdmissionStatus::BodyReceived,
        "the waiting body stays received and undecided"
    );

    take_the_queued_control(&mut incoming_b).await;
    timeout(Duration::from_secs(2), sending)
        .await
        .expect("the waiting relay body should finish once the application took the control")
        .expect("the sending task is joined")
        .expect("the waiting relay body should be delivered");
    let received = timeout(Duration::from_secs(2), incoming_b.recv())
        .await
        .expect("the relay body should reach the application")
        .expect("the peer's incoming queue should remain open");
    assert!(matches!(received.envelope, Envelope::RelayPayload(_)));
    let admission = received
        .relay_admission
        .expect("a received relay body carries its admission");
    assert_eq!(admission.admit(), RelayAdmissionDecision::Admitted);
    assert_eq!(
        transport_a
            .relay_admission_status(&node_b, delivery, timing)
            .await
            .expect("the receiver answers the delivery's status"),
        RelayAdmissionStatus::Admitted
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// A relay body waiting for room in the receiver's full application queue stops waiting once its
/// sender cancels the delivery: the receiver answers that it was cancelled, the body never reaches
/// the application, and the next frame takes the room the application frees.
#[nervix_primitives::test]
async fn a_relay_body_whose_sender_cancels_it_stops_waiting_for_the_full_queue() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        mut incoming_b,
        ..
    } = transports_with_a_full_application_queue().await;
    let payload = relay_payload(&node_a, 0);
    let delivery = payload.delivery;
    let timing = payload.ack_timing;
    let sender = transport_a.clone();
    let target = node_b.clone();
    let sending = nervix_primitives::task::spawn(async move {
        sender.send(&target, Envelope::RelayPayload(payload)).await
    });
    nervix_primitives::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !sending.is_finished(),
        "a relay body must wait while the peer's application queue is full, not be refused"
    );

    assert_eq!(
        transport_a
            .cancel_relay(&node_b, delivery, timing)
            .await
            .expect("the receiver answers the cancellation"),
        RelayAdmissionStatus::Cancelled,
        "a waiting body is cancelled, not refused"
    );
    let sent = timeout(Duration::from_secs(2), sending)
        .await
        .expect("a cancelled relay body stops waiting")
        .expect("the sending task is joined");
    assert!(sent.is_err(), "a cancelled relay body is not delivered");

    take_the_queued_control(&mut incoming_b).await;
    assert!(
        timeout(Duration::from_millis(500), incoming_b.recv())
            .await
            .is_err(),
        "a relay body its sender cancelled must not reach the application"
    );
    timeout(
        Duration::from_secs(2),
        transport_a.send(&node_b, Envelope::Control(ControlEnvelope::Terminate)),
    )
    .await
    .expect("the next control should find the room the application freed")
    .expect("the next control should be delivered");
    let received = timeout(Duration::from_secs(2), incoming_b.recv())
        .await
        .expect("the next control should reach the application")
        .expect("the peer's incoming queue should remain open");
    assert!(matches!(
        received.envelope,
        Envelope::Control(ControlEnvelope::Terminate)
    ));

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// A relay body waiting for room in the receiver's full application queue stops waiting once its
/// sender gives up and resets the stream: it holds no place, never reaches the application, and the
/// receiver no longer counts it as undecided.
#[nervix_primitives::test]
async fn a_relay_body_whose_sender_resets_its_stream_stops_waiting_for_the_full_queue() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        mut incoming_b,
        ..
    } = transports_with_a_full_application_queue().await;
    let payload = relay_payload(&node_a, 0);
    let delivery = payload.delivery;
    let timing = payload.ack_timing;
    let abandoned = timeout(
        Duration::from_millis(500),
        transport_a.send(&node_b, Envelope::RelayPayload(payload)),
    )
    .await;
    assert!(
        abandoned.is_err(),
        "the relay body must still be waiting when its sender gives up"
    );
    // Dropping the send resets its stream, and the reset reaches the peer asynchronously. Room
    // freed before it arrives goes to the waiting body, as it would to any waiter, so the
    // application frees room only after the reset had time to arrive over loopback.
    nervix_primitives::time::sleep(Duration::from_millis(500)).await;
    assert!(
        matches!(
            transport_a
                .relay_admission_status(&node_b, delivery, timing)
                .await
                .expect("the receiver answers the delivery's status"),
            RelayAdmissionStatus::BodyInterrupted
        ),
        "a body whose sender reset its stream is decided as interrupted before admission"
    );

    take_the_queued_control(&mut incoming_b).await;
    assert!(
        timeout(Duration::from_millis(500), incoming_b.recv())
            .await
            .is_err(),
        "a relay body whose sender reset its stream must not reach the application"
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// A relay body waiting for room in the receiver's full application queue is refused once the
/// application closes that queue: the refusal is definite, and its reason names the closed queue.
#[nervix_primitives::test]
async fn a_relay_body_waiting_for_the_full_queue_is_refused_once_the_application_closes_it() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        incoming_b,
        ..
    } = transports_with_a_full_application_queue().await;
    let payload = relay_payload(&node_a, 0);
    let delivery = payload.delivery;
    let timing = payload.ack_timing;
    let sender = transport_a.clone();
    let target = node_b.clone();
    let sending = nervix_primitives::task::spawn(async move {
        sender.send(&target, Envelope::RelayPayload(payload)).await
    });
    nervix_primitives::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !sending.is_finished(),
        "a relay body must wait while the peer's application queue is full, not be refused"
    );

    drop(incoming_b);
    let sent = timeout(Duration::from_secs(2), sending)
        .await
        .expect("a relay body stops waiting once the application closes its queue")
        .expect("the sending task is joined");
    assert!(
        sent.is_err(),
        "a relay body the closed queue refused is not delivered"
    );
    match transport_a
        .relay_admission_status(&node_b, delivery, timing)
        .await
        .expect("the receiver answers the delivery's status")
    {
        RelayAdmissionStatus::Rejected(reason) => assert!(
            reason.contains("closed"),
            "the refusal names the closed queue, got {reason:?}"
        ),
        other => panic!("a body the closed queue refused must be rejected, got {other:?}"),
    }

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}
