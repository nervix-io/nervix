//! Tests of the production consumer batch owner.
//!
//! Layer: test harness.
//! - **Owns.** Batch size, timeout, cancellation, deferred failure and deferred refusal
//!   assertions.
//! - **Depends on.** The production batch reader and transport delivery fixtures.
//! - **Must not know.** Graphs, placement, live brokers or acknowledgement trees.

use std::{num::NonZeroUsize, time::Duration};

use lapin::message::OversizedDelivery;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::IngestorMessage as _;
use nervix_primitives::{
    stream::{iter, wrappers::ReceiverStream},
    sync::mpsc,
};

use super::*;

fn delivery(id: u8) -> Delivery {
    Delivery::mock(u64::from(id), "".into(), "orders".into(), false, vec![id])
}

fn request() -> IngestorBatchRequest {
    IngestorBatchRequest {
        max_messages: NonZeroUsize::new(4).assured("the test requests four messages"),
        batch_timeout: Some(Duration::from_millis(100)),
    }
}

/// The refusal Lapin yields in place of delivery `id`, whose body of 300 bytes is larger than the
/// client's limit of 16.
fn refusal(id: u8) -> Result<Delivery, Error> {
    let refused = OversizedDelivery::mock(
        u64::from(id),
        "".into(),
        "orders".into(),
        false,
        300,
        NonZeroUsize::new(16).assured("sixteen is not zero"),
    );
    Err(lapin::ErrorKind::DeliveryTooLarge(Box::new(refused)).into())
}

/// The delivery tag of the refused delivery a read hands over.
fn refused_tag(read: RabbitMqRead) -> u64 {
    let RabbitMqRead::Refused(refused) = read else {
        panic!("the read hands over a refused delivery");
    };
    refused.delivery_tag
}

fn ids(read: RabbitMqRead) -> Vec<u8> {
    let RabbitMqRead::Batch(batch) = read else {
        panic!("the read hands over a batch, not a refusal");
    };
    let messages = match batch {
        IngestorBatch::Messages(messages) | IngestorBatch::Interrupted { gathered: messages } => {
            messages
        }
        _ => panic!("a consumer batch either returns its deliveries or is interrupted"),
    };
    messages
        .iter()
        .map(|message| message.payload()[0])
        .collect()
}

#[nervix_primitives::test]
async fn a_full_batch_leaves_every_delivery_beyond_its_requested_maximum_for_the_next_read() {
    let stream = iter((1..=5).map(|id| Ok(delivery(id))));
    let mut reader = RabbitMqBatchReader::new(stream);
    let cancellation = IngestorReadCancellation::new();
    let first = reader
        .read(request(), &cancellation)
        .await
        .assured("the stream has a full batch");
    assert_eq!(ids(first), [1, 2, 3, 4]);
    let next = reader
        .read(request(), &cancellation)
        .await
        .assured("the partial batch precedes the stream closure");
    assert_eq!(ids(next), [5]);
}

#[nervix_primitives::test]
async fn a_closed_stream_hands_over_every_gathered_delivery_before_its_failure() {
    let mut reader = RabbitMqBatchReader::new(iter([Ok(delivery(1)), Ok(delivery(2))]));
    let cancellation = IngestorReadCancellation::new();
    let batch = reader
        .read(request(), &cancellation)
        .await
        .assured("gathered deliveries are returned");
    assert_eq!(ids(batch), [1, 2]);
    let failure = reader
        .read(request(), &cancellation)
        .await
        .err()
        .assured("closure is deferred");
    assert!(matches!(
        failure.current_context(),
        RabbitMqQueueIngestorError::ConsumerClosed
    ));
}

#[nervix_primitives::test]
async fn a_transport_failure_keeps_its_typed_cause_after_handing_over_the_batch() {
    let cause: Error =
        lapin::ErrorKind::InvalidConnectionState(lapin::ConnectionState::Closed).into();
    let mut reader = RabbitMqBatchReader::new(iter([Ok(delivery(7)), Err(cause)]));
    let cancellation = IngestorReadCancellation::new();
    let batch = reader
        .read(request(), &cancellation)
        .await
        .assured("the gathered delivery is returned");
    assert_eq!(ids(batch), [7]);
    let failure = reader
        .read(request(), &cancellation)
        .await
        .err()
        .assured("the failure is deferred");
    assert!(matches!(
        failure.current_context(),
        RabbitMqQueueIngestorError::Receive
    ));
    let cause = failure
        .downcast_ref::<Error>()
        .assured("the original driver cause is retained");
    assert!(matches!(
        cause.kind(),
        lapin::ErrorKind::InvalidConnectionState(lapin::ConnectionState::Closed)
    ));
}

#[nervix_primitives::test]
async fn cancellation_hands_over_the_delivery_that_was_already_ready() {
    let (sender, receiver) = mpsc::channel(4);
    sender
        .send(Ok(delivery(3)))
        .await
        .assured("the receiver is held");
    let mut reader = RabbitMqBatchReader::new(ReceiverStream::new(receiver));
    let cancellation = IngestorReadCancellation::new();
    cancellation.cancel();
    let batch = reader
        .read(request(), &cancellation)
        .await
        .assured("cancellation is an ordinary outcome");
    assert!(matches!(
        &batch,
        RabbitMqRead::Batch(IngestorBatch::Interrupted { .. })
    ));
    assert_eq!(ids(batch), [3]);
    let batch = reader
        .read(request(), &cancellation)
        .await
        .assured("an empty interrupted read succeeds");
    assert!(ids(batch).is_empty());
}

#[nervix_primitives::test(start_paused = true)]
async fn the_batch_deadline_starts_after_the_first_delivery_and_leaves_the_next_one_intact() {
    let (sender, receiver) = mpsc::channel(4);
    sender
        .send(Ok(delivery(1)))
        .await
        .assured("the receiver is held");
    let mut reader = RabbitMqBatchReader::new(ReceiverStream::new(receiver));
    let cancellation = IngestorReadCancellation::new();
    let batch = reader
        .read(request(), &cancellation)
        .await
        .assured("the deadline returns a partial batch");
    assert_eq!(ids(batch), [1]);
    sender
        .send(Ok(delivery(2)))
        .await
        .assured("the next read still owns its stream");
    let batch = reader
        .read(request(), &cancellation)
        .await
        .assured("the next deadline returns its own batch");
    assert_eq!(ids(batch), [2]);
}

#[nervix_primitives::test]
async fn an_unrepresentable_batch_deadline_does_not_discard_the_first_delivery() {
    let mut reader = RabbitMqBatchReader::new(iter([Ok(delivery(9))]));
    let cancellation = IngestorReadCancellation::new();
    let request = IngestorBatchRequest {
        batch_timeout: Some(Duration::MAX),
        ..request()
    };
    let batch = reader
        .read(request, &cancellation)
        .await
        .assured("a deadline refusal retains the payload");
    assert_eq!(ids(batch), [9]);
    let failure = reader
        .read(request, &cancellation)
        .await
        .err()
        .assured("the deadline failure is reported next");
    assert!(matches!(
        failure.current_context(),
        RabbitMqQueueIngestorError::BatchDeadline
    ));
}

#[nervix_primitives::test]
async fn a_refusal_ends_the_batch_and_reaches_the_ingestor_after_the_deliveries_before_it() {
    let stream = iter([Ok(delivery(1)), refusal(2), Ok(delivery(3))]);
    let mut reader = RabbitMqBatchReader::new(stream);
    let cancellation = IngestorReadCancellation::new();
    let before = reader
        .read(request(), &cancellation)
        .await
        .assured("the delivery before the refusal is returned");
    assert_eq!(ids(before), [1]);
    let refused = reader
        .read(request(), &cancellation)
        .await
        .assured("the refusal is handed over next");
    assert_eq!(refused_tag(refused), 2);
    let after = reader
        .read(request(), &cancellation)
        .await
        .assured("the consumer goes on after a refusal");
    assert_eq!(ids(after), [3]);
}

#[nervix_primitives::test]
async fn a_refusal_that_arrives_first_is_handed_over_without_a_batch() {
    let refused_size = NonZeroUsize::new(16).assured("sixteen is not zero");
    let mut reader = RabbitMqBatchReader::new(iter([refusal(5), Ok(delivery(6))]));
    let cancellation = IngestorReadCancellation::new();
    let read = reader
        .read(request(), &cancellation)
        .await
        .assured("a refusal is an ordinary outcome");
    let RabbitMqRead::Refused(refused) = read else {
        panic!("the first read hands over the refusal");
    };
    assert_eq!(
        (refused.delivery_tag, refused.body_size, refused.limit),
        (5, 300, refused_size)
    );
    let next = reader
        .read(request(), &cancellation)
        .await
        .assured("the delivery after the refusal arrives");
    assert_eq!(ids(next), [6]);
}

#[nervix_primitives::test]
async fn a_refusal_reaches_the_ingestor_before_a_failure_that_followed_it() {
    let cause: Error =
        lapin::ErrorKind::InvalidConnectionState(lapin::ConnectionState::Closed).into();
    let mut reader = RabbitMqBatchReader::new(iter([Ok(delivery(1)), refusal(2), Err(cause)]));
    let cancellation = IngestorReadCancellation::new();
    assert_eq!(
        ids(reader
            .read(request(), &cancellation)
            .await
            .assured("the gathered delivery is returned")),
        [1]
    );
    assert_eq!(
        refused_tag(
            reader
                .read(request(), &cancellation)
                .await
                .assured("the refusal is handed over before the failure")
        ),
        2
    );
    let failure = reader
        .read(request(), &cancellation)
        .await
        .err()
        .assured("the failure ends the consumer last");
    assert!(matches!(
        failure.current_context(),
        RabbitMqQueueIngestorError::Receive
    ));
}

#[nervix_primitives::test]
async fn a_read_without_a_batch_timeout_returns_its_first_delivery_at_once() {
    let mut reader = RabbitMqBatchReader::new(iter([Ok(delivery(1)), Ok(delivery(2))]));
    let cancellation = IngestorReadCancellation::new();
    let request = IngestorBatchRequest {
        batch_timeout: None,
        ..request()
    };
    let first = reader
        .read(request, &cancellation)
        .await
        .assured("a read takes its first delivery");
    assert_eq!(
        ids(first),
        [1],
        "nothing bounds a further wait, so the read takes no more"
    );
    let next = reader
        .read(request, &cancellation)
        .await
        .assured("the next delivery waits for the next read");
    assert_eq!(ids(next), [2]);
}

#[nervix_primitives::test(start_paused = true)]
async fn cancellation_while_waiting_for_more_hands_over_what_was_gathered() {
    let (sender, receiver) = mpsc::channel(4);
    sender
        .send(Ok(delivery(4)))
        .await
        .assured("the receiver is held");
    let mut reader = RabbitMqBatchReader::new(ReceiverStream::new(receiver));
    let cancellation = nervix_primitives::sync::Arc::new(IngestorReadCancellation::new());
    let cancel = nervix_primitives::task::spawn({
        let cancellation = nervix_primitives::sync::Arc::clone(&cancellation);
        async move {
            nervix_primitives::time::sleep(Duration::from_millis(10)).await;
            cancellation.cancel();
        }
    });
    let read = reader
        .read(request(), &cancellation)
        .await
        .assured("cancellation is an ordinary outcome");
    assert!(matches!(
        &read,
        RabbitMqRead::Batch(IngestorBatch::Interrupted { .. })
    ));
    assert_eq!(ids(read), [4], "the gathered delivery is handed over");
    cancel.await.assured("the cancelling task finishes");
    drop(sender);
}
