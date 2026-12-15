//! Production consumer-batch interleavings, outside the product layer order.
//!
//! Layer: test harness.
//! - **Owns.** Exact handover and ordering when delivery, a delivery Lapin refused for its size,
//!   cancellation and the batch deadline race.
//! - **Depends on.** The production reader, modeled channels and the canonical Shuttle runner.
//! - **Must not know.** Sockets or AMQP acknowledgements; Lapin's mock delivery is opaque payload
//!   storage here, and no claim depends on its internal synchronization.

use std::{num::NonZeroUsize, time::Duration};

use lapin::message::OversizedDelivery;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::IngestorMessage as _;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::{
    stream::wrappers::ReceiverStream,
    sync::{Arc, mpsc},
    time::{clear_triggers, trigger_timeouts},
};

use super::*;

#[derive(Clone, Copy, Debug)]
struct ReadDeadline;

/// What the consumer yields for item `id`: a delivery whose payload is `id`, or, for the `refused`
/// one, the refusal Lapin yields in place of a delivery larger than the client's limit.
fn consumed(id: u8, refused: Option<u8>) -> Result<Delivery, Error> {
    if refused == Some(id) {
        let refused = OversizedDelivery::mock(
            u64::from(id),
            "".into(),
            "orders".into(),
            false,
            300,
            NonZeroUsize::new(16).assured("sixteen is not zero"),
        );
        return Err(lapin::ErrorKind::DeliveryTooLarge(Box::new(refused)).into());
    }
    Ok(Delivery::mock(
        u64::from(id),
        "".into(),
        "orders".into(),
        false,
        vec![id],
    ))
}

/// The item a consumer yielded, as its id: a delivery's payload or a refusal's delivery tag.
fn consumed_id(item: Result<Delivery, Error>) -> u8 {
    match item {
        Ok(delivery) => delivery.data[0],
        Err(error) => match error.kind() {
            lapin::ErrorKind::DeliveryTooLarge(refused) => {
                u8::try_from(refused.delivery_tag).assured("the check refuses a small tag")
            }
            _ => panic!("the broker yields only deliveries and refusals: {error}"),
        },
    }
}

fn handover(deadline_passes: bool, refused: Option<u8>) {
    clear_triggers();
    shuttle::future::block_on(async move {
        shuttle::current::set_label_for_task(shuttle::current::me(), ReadDeadline);
        let cancellation = Arc::new(IngestorReadCancellation::new());
        let (sender, receiver) = mpsc::channel(3);
        let broker = nervix_primitives::task::spawn(async move {
            for id in 1..=3u8 {
                nervix_primitives::task::consume_budget().await;
                sender
                    .send(consumed(id, refused))
                    .await
                    .assured("the reader lives until the broker finishes");
            }
            sender
        });
        let cancel = nervix_primitives::task::spawn({
            let cancellation = Arc::clone(&cancellation);
            async move {
                cancellation.cancel();
            }
        });
        let clock = if deadline_passes {
            Some(nervix_primitives::task::spawn(async {
                trigger_timeouts(|labels| labels.get::<ReadDeadline>().is_some());
            }))
        } else {
            None
        };
        let mut reader = RabbitMqBatchReader::new(ReceiverStream::new(receiver));
        let request = IngestorBatchRequest {
            max_messages: NonZeroUsize::new(3).assured("the check requests three deliveries"),
            // Shuttle expires this only through the modeled clock event above.
            batch_timeout: Some(Duration::from_secs(3_600)),
        };
        let read = reader
            .read(request, &cancellation)
            .await
            .assured("the broker keeps its stream open");
        let (messages, interrupted) = match read {
            RabbitMqRead::Batch(IngestorBatch::Messages(messages)) => (messages, false),
            RabbitMqRead::Batch(IngestorBatch::Interrupted { gathered }) => (gathered, true),
            RabbitMqRead::Refused(_) => panic!("the broker yields a delivery first"),
            RabbitMqRead::Batch(_) => {
                panic!("a connected consumer returns a batch or an interruption")
            }
        };
        let mut received: Vec<u8> = messages
            .iter()
            .map(|message| message.payload()[0])
            .collect();
        let ended_by_refusal = reader.refused.is_some();
        if received.len() < 3 && !deadline_passes && !ended_by_refusal {
            assert!(interrupted, "only cancellation can finish a partial batch");
        }
        if let Some(stashed) = reader.refused.take() {
            received
                .push(u8::try_from(stashed.delivery_tag).assured("the check refuses a small tag"));
        }
        cancel
            .await
            .assured("a panicking modeled task fails the check");
        if let Some(clock) = clock {
            clock.await.assured("the clock task cannot fail");
        }
        drop(broker.await.assured("the broker task cannot fail"));
        while let Some(item) = reader.stream.next().await {
            nervix_primitives::task::consume_budget().await;
            received.push(consumed_id(item));
        }
        assert_eq!(
            received,
            [1, 2, 3],
            "handover plus the remaining stream preserves every delivery and refusal exactly once \
             and in order"
        );
    });
}

#[test]
fn shuttle_a_cancelled_read_hands_over_every_delivery_once_and_in_order() {
    check_interleavings(|| handover(false, None));
}

#[test]
fn shuttle_a_batch_deadline_racing_cancellation_preserves_every_delivery() {
    check_interleavings(|| handover(true, None));
}

#[test]
fn shuttle_a_refusal_racing_cancellation_is_handed_over_once_in_its_place() {
    check_interleavings(|| handover(false, Some(2)));
}

#[test]
fn shuttle_a_refusal_racing_the_batch_deadline_is_handed_over_once_in_its_place() {
    check_interleavings(|| handover(true, Some(2)));
}
