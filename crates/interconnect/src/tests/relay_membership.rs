//! Grant requests of a sender its receiver has not listed as a member of the cluster yet.
//!
//! Layer: test harness.
//!
//! - **Owns.** Assertions that a grant asked by an authenticated sender waits for the membership
//!   that lists that sender rather than being refused, that it holds neither relay memory of its
//!   receiver nor room on its connection meanwhile, and that a grant whose own wait ends first
//!   leaves its delivery to be asked for again.
//! - **Depends on.** The authenticated interconnect test fixture and its transports' membership.
//! - **Must not know.** How membership is decided, or what a relay payload carries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use arch_into::ArchInto as _;

use super::{
    relay_grant_capacity::registered_rows,
    relay_row_descriptions::{DESCRIBED_ROW_BYTES, received_rows},
    *,
};

/// A one-byte batch of `rows` rows at the first position of the channel `channel` names, whose
/// sender lets its receiver hold the grant for twenty-five times `alive_interval`.
fn unlisted_sender_payload(
    channel: u8,
    rows: usize,
    alive_interval: Duration,
    sender: &ClusterNodeName,
) -> RelayPayload {
    RelayPayload {
        ack_timing: nervix_models::RemoteAckTiming {
            remote_ack_alive_interval: alive_interval,
            ..nervix_models::RemoteAckTiming::default()
        },
        admission: Some(registration(u64::from(channel), sender)),
        ..registered_rows(channel, rows, 4096, sender)
    }
}

/// A node that was frozen or cut off for a while reaches the others over new connections before
/// each of them lists it as a member again. The grant it asks one of them for in between waits, and
/// is granted once that node lists it.
#[nervix_primitives::test]
async fn a_grant_asked_before_the_receiver_lists_its_sender_waits_and_is_granted_once_it_does() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        executor_b,
        mut incoming_b,
        ..
    } = connected_transports().await;
    transport_b.replace_live_nodes(&BTreeSet::from([node_b.clone()]));
    let payload = unlisted_sender_payload(41, 0, Duration::from_millis(100), &node_a);

    let sender = transport_a.clone();
    let receiver = node_b.clone();
    let sending = nervix_primitives::task::spawn(async move {
        sender
            .send(&receiver, Envelope::RelayPayload(payload))
            .await
    });
    nervix_primitives::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !sending.is_finished(),
        "a receiver holds the grant of a sender it has not listed yet back instead of refusing it"
    );
    assert_eq!(
        executor_b.memory(MemoryClass::Relay).reserved_bytes,
        0,
        "a grant that waits for membership holds no relay memory"
    );
    assert_eq!(transport_b.snapshot().relay_attempts, 0);

    transport_b.replace_live_nodes(&BTreeSet::from([node_a, node_b]));
    timeout(Duration::from_secs(10), sending)
        .await
        .expect("the membership that lists the sender ends the grant's wait")
        .expect("the sending task is joined")
        .expect("the delivery is granted once the receiver lists its sender");
    let received = timeout(Duration::from_secs(10), incoming_b.recv())
        .await
        .expect("the granted relay should enter the application queue")
        .expect("the application queue should remain open");
    assert!(matches!(received.envelope, Envelope::RelayPayload(_)));
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// A receiver holds a grant only for as long as its sender lets it. A sender that is still not
/// listed by then gets an answer without a verdict on its delivery, and the same delivery is
/// granted when it is asked for again after the receiver lists its sender.
#[nervix_primitives::test]
async fn a_grant_whose_sender_stays_unlisted_through_its_wait_is_granted_when_asked_again() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        mut incoming_b,
        ..
    } = connected_transports().await;
    transport_b.replace_live_nodes(&BTreeSet::from([node_b.clone()]));
    // The receiver may hold this delivery's grant for 200 milliseconds.
    let payload = unlisted_sender_payload(42, 0, Duration::from_millis(8), &node_a);

    let progress = RelaySendProgress::default();
    let question = transport_a
        .relay_question_charged(&payload)
        .await
        .expect("the delivery's question fits the relay budget");
    let asked_at = Instant::now();
    let error = transport_a
        .send_relay(&node_b, payload.clone(), &question, &progress)
        .await
        .expect_err("a grant whose sender stays unlisted is not issued");
    assert!(
        matches!(error.current_context(), TransportError::RelayIndeterminate),
        "{error:?}"
    );
    assert!(
        asked_at.elapsed() >= Duration::from_millis(200),
        "the receiver holds the grant for as long as its sender lets it"
    );
    assert_eq!(
        progress.undecided_run(),
        None,
        "no run was handed the body, so none can have admitted the batch"
    );

    transport_b.replace_live_nodes(&BTreeSet::from([node_a, node_b.clone()]));
    transport_a
        .send(&node_b, Envelope::RelayPayload(payload))
        .await
        .expect("the same delivery is granted once the receiver lists its sender");
    let received = timeout(Duration::from_secs(10), incoming_b.recv())
        .await
        .expect("the granted relay should enter the application queue")
        .expect("the application queue should remain open");
    assert!(matches!(received.envelope, Envelope::RelayPayload(_)));
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// Grants that wait for membership stay on the relay connection, leaving the management connection
/// untouched for gossip and health probes, however many rows each grant request describes.
#[nervix_primitives::test]
async fn grants_that_wait_for_membership_leave_their_connection_to_health_probes() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        executor_b,
        mut incoming_b,
        ..
    } = connected_transports().await;
    let receiver_run = ClusterNodeIdentity::new(node_b.clone(), ClusterNodeIncarnation::new(1));
    let answer = receiver_run.clone();
    transport_b
        .register_handler::<ApplicationHealthProbe, _, _>(move |_, _| {
            let answer = answer.clone();
            async move { answer }
        })
        .expect("the receiver registers its health probe");
    transport_b.replace_live_nodes(&BTreeSet::from([node_b.clone()]));
    // Each request would fill the receive window of its stream, and all of them together that of
    // the connection.
    let options = TransportOptions::default();
    let stream_window: usize = options.initial_stream_window_bytes.arch_into();
    let rows = stream_window.div_ceil(DESCRIBED_ROW_BYTES);
    let requests = options
        .initial_connection_window_bytes
        .div_ceil(options.initial_stream_window_bytes);
    let requests = u8::try_from(requests).expect("a connection's window holds few of its streams'");
    let mut sending = nervix_primitives::task::JoinSet::new();
    for channel in 1..=requests {
        let payload = unlisted_sender_payload(channel, rows, Duration::from_secs(1), &node_a);
        let sender = transport_a.clone();
        let receiver = node_b.clone();
        sending.spawn(async move {
            sender
                .send(&receiver, Envelope::RelayPayload(payload))
                .await
        });
    }
    let asked = || transport_a.snapshot().leased_streams[PoolClass::Relay.index()];
    timeout(Duration::from_secs(10), async {
        while asked() < usize::from(requests) {
            nervix_primitives::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("every grant is asked for at once");
    assert_eq!(
        transport_a.snapshot().leased_streams[PoolClass::Management.index()],
        0,
        "held relay grants hold no management stream"
    );
    nervix_primitives::time::sleep(Duration::from_millis(500)).await;

    // The receiver may hold these grants for 25 seconds.
    let probed = timeout(
        Duration::from_secs(10),
        transport_a.request(&node_b, ApplicationHealthProbe),
    )
    .await
    .expect("a health probe crosses the connection beside the held grants")
    .expect("the receiver answers the health probe");
    assert_eq!(probed, receiver_run);
    assert!(asked() >= usize::from(requests), "every grant still waits");
    assert_eq!(executor_b.memory(MemoryClass::Relay).reserved_bytes, 0);
    assert_eq!(transport_b.snapshot().relay_attempts, 0);

    transport_b.replace_live_nodes(&BTreeSet::from([node_a, node_b]));
    for _ in 1..=requests {
        assert_eq!(received_rows(&mut incoming_b).await, rows);
    }
    while let Some(sent) = sending.join_next().await {
        sent.expect("the sending task is joined")
            .expect("each delivery is granted once the receiver lists its sender");
    }
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}
