//! Relay batches with more rows than one of their two nodes describes in one message.
//!
//! Layer: test harness.
//!
//! - **Owns.** Assertions that a grant request too long for its sender or for its receiver is
//!   refused with a typed reason, that the refusal leaves nothing behind on either node, and that a
//!   part of the batch takes the position the whole batch left unused.
//! - **Depends on.** The authenticated interconnect test fixture and the fixtures of small relay
//!   budgets.
//! - **Must not know.** What a relay payload carries or how the runtime cuts a batch.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use arch_into::ArchInto as _;

use super::{
    relay_grant_capacity::{registered_rows, small_relay_executor, transports_receiving_within},
    *,
};

/// The least a grant request grows with each row: its two watermarks and its acknowledgement
/// registration.
pub(super) const DESCRIBED_ROW_BYTES: usize = 48;

/// Rows that take three times the 64 KiB a small node allows one message.
const ROWS_TOO_MANY: usize = 4096;

/// Rows a small node describes in one message and whose acknowledgements it can follow.
const PART_ROWS: usize = 300;

/// How long a wait for something that must happen may take on a loaded host.
const HANG_GUARD: Duration = Duration::from_secs(30);

/// Sends `payload` to `receiving` as a delivery does, asking with the question it writes first.
async fn send_asking(
    sender: &Transport,
    receiving: &ClusterNodeName,
    payload: RelayPayload,
    progress: &RelaySendProgress,
) -> Result<(), Report<TransportError>> {
    let question = sender.relay_question_charged(&payload).await?;
    sender
        .send_relay(receiving, payload, &question, progress)
        .await
}

/// The next delivery `incoming` hands to the application, by the rows it describes.
pub(super) async fn received_rows(incoming: &mut IncomingEnvelopes) -> usize {
    let received = timeout(HANG_GUARD, incoming.recv())
        .await
        .expect("the granted delivery should enter the application queue")
        .expect("the application queue should remain open");
    let Envelope::RelayPayload(received) = received.envelope else {
        panic!("the granted delivery is the relay payload");
    };
    received.metadata.len()
}

/// A node that cannot describe every row of a batch in one message refuses the batch before it
/// asks its receiver for anything. No receiver learns of the delivery, so neither node counts a
/// refusal, and a part of the batch takes the delivery's position.
#[nervix_primitives::test]
async fn a_batch_its_sender_cannot_describe_at_once_reaches_nobody_and_leaves_its_position() {
    let ConnectedTransports {
        transport_a: receiver,
        transport_b: sender,
        node_a: receiving,
        node_b: sending,
        executor_b: small,
        _incoming_a: mut incoming,
        ..
    } = transports_receiving_within(small_relay_executor()).await;
    sender.register_outbound_target(
        receiving.clone(),
        NodeEndpoint::new("localhost", receiver.local_addr().port()),
    );
    let progress = RelaySendProgress::default();

    let refusal = timeout(
        HANG_GUARD,
        send_asking(
            &sender,
            &receiving,
            registered_rows(11, ROWS_TOO_MANY, 4096, &sending),
            &progress,
        ),
    )
    .await
    .expect("the refusal waits for nothing")
    .expect_err("sixty-four kibibytes never describe four thousand rows");
    assert!(
        matches!(
            refusal.current_context(),
            TransportError::RelayRowDescriptions { limit }
                if *limit == small.limits().relay_encoded_bytes.as_u64()
        ),
        "the refusal names the limit of the node that describes the rows, not {refusal:?}"
    );
    assert!(
        !refusal.current_context().is_transient(),
        "the same batch is refused the same way every time"
    );
    assert_eq!(
        progress.receiver_run(),
        None,
        "nothing of the batch was sent"
    );
    assert_eq!(
        small.data_memory().total_bytes,
        0,
        "the description that did not fit keeps no memory"
    );
    for transport in [&sender, &receiver] {
        let counted = transport.snapshot().counters.relay_grant_refusals;
        assert_eq!(counted.iter().flatten().sum::<u64>(), 0);
    }

    sender
        .send(
            &receiving,
            Envelope::RelayPayload(registered_rows(11, PART_ROWS, 4096, &sending)),
        )
        .await
        .expect("a part of the batch takes the unused position");
    assert_eq!(received_rows(&mut incoming).await, PART_ROWS);
    sender.shutdown(crate::test_teardown_ceiling()).await;
    receiver.shutdown(crate::test_teardown_ceiling()).await;
}

/// A receiver answers a grant request it will not read before the request has arrived, and its
/// sender hears the answer while it still sends. The receiver gives back the room that what it
/// left unread took on the connection: many such requests in a row would otherwise use the
/// connection up for everything else. Both nodes count each refusal, the receiver keeps nothing of
/// the delivery, and a part of the batch takes its position.
#[nervix_primitives::test]
async fn a_batch_its_receiver_will_not_read_about_is_refused_early_and_leaves_its_position() {
    let ConnectedTransports {
        transport_a: sender,
        transport_b: receiver,
        node_a: sending,
        node_b: receiving,
        mut incoming_b,
        ..
    } = transports_receiving_within(small_relay_executor()).await;
    let options = TransportOptions::default();
    let stream_window: usize = options.initial_stream_window_bytes.arch_into();
    assert!(
        ROWS_TOO_MANY * DESCRIBED_ROW_BYTES > stream_window,
        "the sender must still be sending the request when the answer arrives"
    );
    // Each refused request leaves up to a whole stream window unread.
    let requests_that_fill_the_connection = options
        .initial_connection_window_bytes
        .div_ceil(options.initial_stream_window_bytes);
    let refusals = 4 * requests_that_fill_the_connection;

    for _ in 0..refusals {
        let progress = RelaySendProgress::default();
        let refusal = timeout(
            HANG_GUARD,
            send_asking(
                &sender,
                &receiving,
                registered_rows(12, ROWS_TOO_MANY, 4096, &sending),
                &progress,
            ),
        )
        .await
        .expect("the receiver answers every request, the last one like the first")
        .expect_err("sixty-four kibibytes never describe four thousand rows");
        assert!(
            matches!(
                refusal.current_context(),
                TransportError::RelayGrantRefused(RelayGrantRefusal::RowDescriptions)
            ),
            "the receiver's own reason reaches the sender, not {refusal:?}"
        );
        assert_eq!(
            progress.undecided_run(),
            None,
            "the receiver holds nothing of it"
        );
    }
    assert!(!RelayGrantRefusal::RowDescriptions.is_capacity());
    for (transport, direction) in [
        (&receiver, ConnectionDirection::Inbound),
        (&sender, ConnectionDirection::Outbound),
    ] {
        let counted = transport.snapshot().counters.relay_grant_refusals[direction.index()];
        assert_eq!(
            counted[RelayGrantRefusal::RowDescriptions.index()],
            u64::from(refusals)
        );
    }

    sender
        .send(
            &receiving,
            Envelope::RelayPayload(registered_rows(12, PART_ROWS, 4096, &sending)),
        )
        .await
        .expect("a part of the batch takes the unused position");
    assert_eq!(received_rows(&mut incoming_b).await, PART_ROWS);
    assert!(matches!(
        incoming_b.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    sender.shutdown(crate::test_teardown_ceiling()).await;
    receiver.shutdown(crate::test_teardown_ceiling()).await;
}
