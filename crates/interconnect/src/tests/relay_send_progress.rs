//! What a relay delivery's sender learns about whether its sends reached the receiver.
//!
//! Layer: test harness.
//!
//! - **Owns.** Assertions that a relay send records the start of an exchange only once its
//!   delivery can have reached the receiver, and the run that may hold its body undecided from the
//!   moment the body leaves until that run refuses it, whether the send succeeds, fails or is
//!   abandoned.
//! - **Depends on.** The authenticated interconnect test fixture and the public relay send.
//! - **Must not know.** What a relay payload carries or what the runtime does with it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::{ClusterNodeIdentity, ClusterNodeIncarnation};

use super::*;

fn progress_payload(sender: &ClusterNodeName, sequence: u64) -> RelayPayload {
    RelayPayload {
        ack_timing: nervix_models::RemoteAckTiming::default(),
        decoded_bytes: 0,
        delivery: RelayDelivery {
            channel_incarnation: [93; 16],
            sequence,
        },
        route: crate::RelayPayloadRoute::Ingress { installed_by: None },
        domain: DomainName::parse("progress").expect("the fixture domain is valid"),
        relay: RelayName::parse("records").expect("the fixture relay is valid"),
        unit: nervix_models::Unit::SINGLE,
        branch: None,
        batch_ipc: Executor::default()
            .try_charge_owned(MemoryClass::Relay, vec![7; 8])
            .expect("an eight-byte body fits the relay budget"),
        metadata: Vec::new(),
        acks: Vec::new(),
        admission: Some(registration(sequence, sender)),
    }
}

/// The ask with which `sender` hands `payload` over.
async fn ask_with(sender: &Transport, payload: RelayPayload) -> RelayAsk {
    sender
        .relay_ask(payload)
        .await
        .expect("the fixture's request fits relay memory")
}

/// A send to a peer this node has no connection to waits for one and sends nothing meanwhile, so
/// abandoning it leaves the delivery with no attempt on the receiver.
#[nervix_primitives::test]
async fn an_abandoned_relay_send_that_found_no_connection_started_no_exchange() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        ..
    } = bound_transports_with_options(TransportOptions::default()).await;
    let progress = RelaySendProgress::default();
    let ask = ask_with(&transport_a, progress_payload(&node_a, 0)).await;
    let mut send = Box::pin(transport_a.send_relay(&node_b, &ask, &progress));

    assert!(
        send.as_mut().now_or_never().is_none(),
        "a send to a peer without a target waits for one"
    );
    drop(send);
    assert_eq!(
        progress.receiver_run(),
        None,
        "a send abandoned while it waited for a connection reached no receiver"
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// A send that reaches its receiver records the exchange, with the receiver run it addressed.
#[nervix_primitives::test]
async fn a_relay_send_that_reached_its_receiver_records_the_exchange() {
    let mut pair = connected_transports().await;
    let progress = RelaySendProgress::default();

    let ask = ask_with(&pair.transport_a, progress_payload(&pair.node_a, 0)).await;
    assert!(!progress.may_be_held(), "nothing was asked yet");
    pair.transport_a
        .send_relay(&pair.node_b, &ask, &progress)
        .await
        .expect("the connected peer receives the relay body");
    assert!(progress.may_be_held(), "the receiver holds the batch");
    let received = timeout(Duration::from_secs(10), pair.incoming_b.recv())
        .await
        .expect("the body arrives within the fixture deadline")
        .expect("the receiver remains connected");
    assert!(matches!(received.envelope, Envelope::RelayPayload(_)));
    let receiver_run = pair
        .transport_b
        .next_coordination_identity()
        .expect("the receiver allocates an identity of its own run")
        .process_epoch();
    assert_eq!(
        progress.receiver_run(),
        Some(receiver_run),
        "a delivery whose body reached its receiver started an exchange with the receiver's run"
    );

    pair.transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    pair.transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

/// Membership can temporarily take a peer out of its live set while retaining its endpoint for
/// health probes. The first relay delivery after it returns must reach that live peer.
#[nervix_primitives::test]
async fn a_relay_delivery_reaches_a_peer_whose_endpoint_stayed_during_its_absence() {
    let mut pair = connected_transports().await;
    let endpoint = NodeEndpoint::new("localhost", pair.transport_b.local_addr().port());
    let targets = BTreeMap::from([(pair.node_b.clone(), endpoint)]);
    let receiver = ClusterNodeIdentity::new(pair.node_b.clone(), ClusterNodeIncarnation::new(1));
    let probe_identity = receiver.clone();
    pair.transport_b
        .register_handler::<ApplicationHealthProbe, _, _>(move |_, _| {
            let identity = probe_identity.clone();
            async move { identity }
        })
        .expect("the receiver registers its health probe");
    assert_eq!(
        pair.transport_a
            .probe_health(&pair.node_b)
            .await
            .expect("the first probe establishes a management connection"),
        receiver
    );
    assert_eq!(
        pair.transport_a.peer_run(&pair.node_b),
        Some(run_of(&pair.transport_b))
    );

    pair.transport_a.keep_outbound_targets(&targets);
    pair.transport_a
        .replace_live_nodes(&BTreeSet::from([pair.node_a.clone()]));
    pair.transport_a.replace_outbound_targets(&BTreeMap::new());
    assert_eq!(pair.transport_a.peer_run(&pair.node_b), None);
    assert_eq!(
        pair.transport_a
            .probe_health(&pair.node_b)
            .await
            .expect("the retained management connection still carries health probes"),
        receiver
    );

    pair.transport_a.keep_outbound_targets(&BTreeMap::new());
    pair.transport_a
        .replace_live_nodes(&BTreeSet::from([pair.node_a.clone(), pair.node_b.clone()]));
    pair.transport_a.replace_outbound_targets(&targets);

    let progress = RelaySendProgress::default();
    let ask = ask_with(&pair.transport_a, progress_payload(&pair.node_a, 0)).await;
    timeout(
        Duration::from_secs(10),
        pair.transport_a.send_relay(&pair.node_b, &ask, &progress),
    )
    .await
    .expect("the returning peer accepts a relay send within the fixture deadline")
    .expect("the relay reaches the live peer at its retained endpoint");
    let received = timeout(Duration::from_secs(10), pair.incoming_b.recv())
        .await
        .expect("the first relay body reaches the peer within the fixture deadline")
        .expect("the receiver remains connected");
    assert_eq!(
        received
            .relay_admission
            .expect("the relay body carries its admission")
            .admit(),
        RelayAdmissionDecision::Admitted
    );

    pair.transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    pair.transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

/// A pair whose application queues hold one item each, connected both ways.
async fn one_item_pair() -> ConnectedTransports {
    let pair = connected_transports_with_options(TransportOptions {
        incoming_queue_capacity: 1,
        ..TransportOptions::default()
    })
    .await;
    pair.transport_b.register_outbound_target(
        pair.node_a.clone(),
        NodeEndpoint::new("localhost", pair.transport_a.local_addr().port()),
    );
    pair
}

/// The process epoch of `transport`'s run.
fn run_of(transport: &Transport) -> u64 {
    transport
        .next_coordination_identity()
        .expect("a transport allocates an identity of its own run")
        .process_epoch()
}

/// Opens the fixture channel: its first batch is admitted and its outcome reaches the sender.
async fn open_channel(pair: &mut ConnectedTransports) {
    let progress = RelaySendProgress::default();
    let ask = ask_with(&pair.transport_a, progress_payload(&pair.node_a, 0)).await;
    pair.transport_a
        .send_relay(&pair.node_b, &ask, &progress)
        .await
        .expect("the connected peer receives the opening body");
    let received = timeout(Duration::from_secs(10), pair.incoming_b.recv())
        .await
        .expect("the body arrives within the fixture deadline")
        .expect("the receiver remains connected");
    assert_eq!(
        received
            .relay_admission
            .expect("a relay body carries its reserved admission")
            .admit(),
        RelayAdmissionDecision::Admitted
    );
    answer(pair, 0, RemoteAckOutcome::Ack).await;
}

/// Answers the delivery at position `sequence` of the channel with `outcome`, as the receiver's
/// application does.
async fn answer(pair: &mut ConnectedTransports, sequence: u64, outcome: RemoteAckOutcome) {
    // The sender's one-item queue also takes the receiver's progress reports, so the terminal
    // outcome is sent while the sender drains them.
    let resolution = registration(sequence, &pair.node_a).resolution(outcome);
    let sending = pair
        .transport_b
        .send(&pair.node_a, Envelope::Ack(resolution.clone()));
    let incoming_a = &mut pair._incoming_a;
    let draining = timeout(Duration::from_secs(10), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            let received = incoming_a
                .recv()
                .await
                .expect("the sender remains connected");
            if let Envelope::Ack(ack) = received.envelope
                && ack == resolution
            {
                break;
            }
        }
    });
    let (sent, drained) = futures_util::future::join(sending, draining).await;
    sent.expect("the admission outcome crosses the authenticated connection");
    drained.expect("the admission outcome returns within the fixture deadline");
}

/// Sends the channel's second batch while the receiver's one-item application queue is full, and
/// closes that queue while the body waits for a place in it, so the receiver takes the body and
/// refuses it, and the send fails without learning that.
async fn send_into_a_queue_its_application_closes(
    pair: &mut ConnectedTransports,
    progress: &RelaySendProgress,
) {
    let ConnectedTransports {
        transport_a,
        node_a,
        node_b,
        incoming_b,
        ..
    } = pair;
    let (transport_a, node_b) = (&*transport_a, &*node_b);
    transport_a
        .send(node_b, Envelope::Control(ControlEnvelope::Terminate))
        .await
        .expect("the general message fills the receiver's application queue");
    let payload = progress_payload(node_a, 1);
    let delivery = payload.delivery;
    let timing = payload.ack_timing;
    let ask = ask_with(transport_a, payload).await;
    let sending = transport_a.send_relay(node_b, &ask, progress);
    let closing = async {
        timeout(Duration::from_secs(10), async {
            loop {
                nervix_primitives::task::consume_budget().await;
                let status = transport_a
                    .relay_admission_status(node_b, delivery, timing)
                    .await
                    .expect("the receiver answers the delivery's status");
                if status == RelayAdmissionStatus::BodyReceived {
                    break;
                }
                nervix_primitives::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the receiver holds the body while its application queue is full");
        incoming_b.close();
    };
    let (sent, ()) = futures_util::future::join(sending, closing).await;
    let error = sent.expect_err("a closed application queue takes no body");
    assert!(
        matches!(
            error.current_context(),
            TransportError::Http2(_) | TransportError::Closed(_)
        ),
        "the refusal resets the body's stream: {error:?}"
    );
}

/// A body handed over leaves the delivery undecided with the run it was handed to until that run
/// answers that it refused the batch. The refusal decides it: the run never admitted the batch.
#[nervix_primitives::test]
async fn a_body_its_receiver_refused_is_undecided_until_the_refusal_is_answered() {
    let mut pair = one_item_pair().await;
    open_channel(&mut pair).await;
    let progress = RelaySendProgress::default();
    assert_eq!(progress.undecided_run(), None);

    send_into_a_queue_its_application_closes(&mut pair, &progress).await;
    assert_eq!(
        progress.undecided_run(),
        Some(run_of(&pair.transport_b)),
        "the run that took the body may have admitted it"
    );
    let ask = ask_with(&pair.transport_a, progress_payload(&pair.node_a, 1)).await;
    let error = pair
        .transport_a
        .send_relay(&pair.node_b, &ask, &progress)
        .await
        .expect_err("a refused delivery stays refused");
    assert!(
        matches!(error.current_context(), TransportError::RelayRejected(_)),
        "{error:?}"
    );
    assert_eq!(
        progress.undecided_run(),
        None,
        "the run's refusal proves that it never admitted the batch"
    );
    assert!(
        !progress.may_be_held(),
        "a refused attempt leaves nothing at the receiver"
    );

    pair.transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    pair.transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

/// A batch that the receiver's application gave back is told to its sender as owned elsewhere,
/// whatever words the delivery's answer carries: before that answer, after it, when only the
/// position's outcome is left at the receiver, and to the same ask sent once more. It is never
/// admitted.
#[nervix_primitives::test]
async fn a_batch_its_receiver_gave_back_is_told_as_owned_elsewhere() {
    let mut pair = one_item_pair().await;
    open_channel(&mut pair).await;
    let payload = progress_payload(&pair.node_a, 1);
    let delivery = payload.delivery;
    let timing = payload.ack_timing;
    let ask = ask_with(&pair.transport_a, payload).await;
    let progress = RelaySendProgress::default();
    pair.transport_a
        .send_relay(&pair.node_b, &ask, &progress)
        .await
        .expect("the receiver takes the body");
    let admission = pair
        .incoming_b
        .recv()
        .await
        .expect("the receiver remains connected")
        .relay_admission
        .expect("a relay body carries its reserved admission");
    admission.give_back();
    assert_eq!(
        admission.admit(),
        RelayAdmissionDecision::Cancelled,
        "a batch given back is never admitted"
    );
    assert_eq!(
        pair.transport_a
            .relay_admission_status(&pair.node_b, delivery, timing)
            .await
            .expect("the receiver answers the delivery's status"),
        RelayAdmissionStatus::OwnedElsewhere
    );

    answer(
        &mut pair,
        1,
        RemoteAckOutcome::NoAck("another node owns the relay".to_string()),
    )
    .await;
    drop(admission);
    assert_eq!(
        pair.transport_a
            .cancel_relay(&pair.node_b, delivery, timing)
            .await
            .expect("the receiver answers the cancellation"),
        RelayAdmissionStatus::OwnedElsewhere,
        "the answer's words do not replace the verdict"
    );
    let error = pair
        .transport_a
        .send_relay(&pair.node_b, &ask, &progress)
        .await
        .expect_err("a batch given back stays given back");
    assert!(
        matches!(error.current_context(), TransportError::RelayOwnedElsewhere),
        "{error:?}"
    );
    assert_eq!(
        progress.undecided_run(),
        None,
        "the verdict proves that the run never admitted the batch"
    );

    pair.transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    pair.transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

/// The run that replaces one whose body outcome its sender never learned cannot decide the delivery:
/// it never opened the channel, so it refuses the delivery's grant and answers its cancellation as
/// indeterminate, and the delivery stays undecided with the run that took its body.
#[nervix_primitives::test]
async fn a_body_whose_run_ended_stays_undecided_with_that_run() {
    let mut pair = one_item_pair().await;
    open_channel(&mut pair).await;
    let progress = RelaySendProgress::default();
    send_into_a_queue_its_application_closes(&mut pair, &progress).await;
    let ended = run_of(&pair.transport_b);
    pair.transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;

    let (replacement, _incoming) = Transport::bind(
        "127.0.0.1:0".parse().expect("test address should be valid"),
        localhost_identity("test-cluster", pair.node_b.clone()),
        pair._authority.issue("test-cluster", &pair.node_b),
        TransportOptions::default(),
        Executor::default(),
        test_resolver().await,
    )
    .await
    .expect("the receiver's next run binds");
    replacement.replace_live_nodes(&BTreeSet::from([pair.node_a.clone(), pair.node_b.clone()]));
    pair.transport_a.register_outbound_target(
        pair.node_b.clone(),
        NodeEndpoint::new("localhost", replacement.local_addr().port()),
    );
    let ask = ask_with(&pair.transport_a, progress_payload(&pair.node_a, 1)).await;
    let refused = timeout(Duration::from_secs(30), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            let error = pair
                .transport_a
                .send_relay(&pair.node_b, &ask, &progress)
                .await
                .expect_err("the next run never opened the channel");
            // The sender's correlation with the ended run answers first.
            if matches!(
                error.current_context(),
                TransportError::RelayGrantRefused(_)
            ) {
                return error;
            }
        }
    })
    .await
    .expect("the sender reaches the receiver's next run");
    assert!(
        matches!(
            refused.current_context(),
            TransportError::RelayGrantRefused(RelayGrantRefusal::ChannelUnopened)
        ),
        "{refused:?}"
    );
    assert_eq!(progress.receiver_run(), Some(run_of(&replacement)));
    assert_eq!(
        progress.undecided_run(),
        Some(ended),
        "only the run that took the body can decide the delivery"
    );
    let delivery = progress_payload(&pair.node_a, 1).delivery;
    let timing = nervix_models::RemoteAckTiming::default();
    assert_eq!(
        pair.transport_a
            .cancel_relay(&pair.node_b, delivery, timing)
            .await
            .expect("the next run answers the cancellation"),
        RelayAdmissionStatus::Indeterminate
    );
    assert_eq!(
        pair.transport_a
            .relay_admission_status(&pair.node_b, delivery, timing)
            .await
            .expect("the next run answers the query"),
        RelayAdmissionStatus::Indeterminate
    );

    pair.transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    replacement.shutdown(crate::test_teardown_ceiling()).await;
}

/// A node's application ends before its transport when it stops. Its transport then issues no grant
/// whose body it could only refuse: it refuses the grant for capacity, so the sender holds the
/// delivery back with the body still its own, and no run ever holds the delivery undecided.
#[nervix_primitives::test]
async fn a_receiver_whose_application_ended_refuses_grants_for_capacity() {
    let pair = connected_transports().await;
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        incoming_b,
        ..
    } = pair;
    drop(incoming_b);
    let progress = RelaySendProgress::default();
    let ask = ask_with(&transport_a, progress_payload(&node_a, 0)).await;
    let error = transport_a
        .send_relay(&node_b, &ask, &progress)
        .await
        .expect_err("an ended application takes no batch");
    assert!(
        matches!(
            error.current_context(),
            TransportError::RelayGrantRefused(RelayGrantRefusal::QueueItem)
        ),
        "{error:?}"
    );
    assert_eq!(progress.receiver_run(), Some(run_of(&transport_b)));
    assert_eq!(progress.undecided_run(), None);
    assert!(
        !progress.may_be_held(),
        "a refused grant leaves nothing at the receiver"
    );
    assert_eq!(transport_b.snapshot().relay_attempts, 0);

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}
