//! The RabbitMQ consumer's batch read owner.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Gathering a requested batch, its physical deadline, cancellation handover, and a
//!   transport failure or a delivery Lapin refused for its size, each deferred until every
//!   delivery gathered before it has reached the host.
//! - **Depends on.** The connector read contract, the primitive clock, the consumer stream, and the
//!   crate's answer owner for the typed cause of a failed receive.
//! - **Must not know.** Graphs, acknowledgement trees, placement, or Plexus Models.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns bounded consumer batch reads")
)]

use error_stack::Report;
use lapin::{
    Error, ErrorKind,
    message::{Delivery, OversizedDelivery},
};
use nervix_connector::{IngestorBatch, IngestorBatchRequest, IngestorReadCancellation};
use nervix_primitives::{
    stream::{Stream, StreamExt as _},
    time::{Instant, timeout_at},
};

use super::{
    RabbitMqQueueIngestorError, RabbitMqQueueIngestorMessage, RabbitMqQueueIngestorResult,
};
use crate::answer::BrokerAnswer;

/// What one read of the consumer hands its ingestor.
pub(super) enum RabbitMqRead {
    /// Deliveries for the host, or what a read the host cancelled had gathered.
    Batch(IngestorBatch<RabbitMqQueueIngestorMessage>),
    /// A delivery whose body is larger than the client's `max_message_size`. Lapin read its body
    /// past without assembling it; the ingestor settles the delivery and reports it.
    Refused(Box<OversizedDelivery>),
}

/// What draining a cancelled consumer stream yielded before its `None` terminator.
pub(super) struct DrainedConsumer {
    pub(super) deliveries: Vec<Delivery>,
    pub(super) refused: Vec<OversizedDelivery>,
}

/// What the consumer yielded next: a delivery, or the refusal Lapin yields in place of one.
#[expect(
    clippy::large_enum_variant,
    reason = "a delivery moves straight into its message, so it stays inline rather than costing \
              an allocation on every read; only the rare refusal Lapin already boxed is boxed"
)]
enum Received {
    Delivery(Delivery),
    Refused(Box<OversizedDelivery>),
}

pub(super) struct RabbitMqBatchReader<S> {
    stream: S,
    /// A refusal that arrived while a batch was gathered: the next read hands it over, after the
    /// deliveries gathered before it.
    refused: Option<Box<OversizedDelivery>>,
    failure: Option<Report<RabbitMqQueueIngestorError>>,
}

impl<S> RabbitMqBatchReader<S>
where
    S: Stream<Item = Result<Delivery, Error>> + Unpin,
{
    pub(super) fn new(stream: S) -> Self {
        Self {
            stream,
            refused: None,
            failure: None,
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "polls the connector-owned consumer stream at its driver \
                                   boundary; the reader owns the batch, deadline and \
                                   cancellation handover")
    )]
    pub(super) async fn read(
        &mut self,
        request: IngestorBatchRequest,
        cancellation: &IngestorReadCancellation,
    ) -> RabbitMqQueueIngestorResult<RabbitMqRead> {
        if let Some(refused) = self.refused.take() {
            return Ok(RabbitMqRead::Refused(refused));
        }
        if let Some(failure) = self.failure.take() {
            return Err(failure);
        }
        let Some(first) = cancellation.unless_cancelled(self.stream.next()).await else {
            return Ok(RabbitMqRead::Batch(IngestorBatch::Interrupted {
                gathered: Vec::new(),
            }));
        };
        let first = match Self::received(first)? {
            Received::Delivery(delivery) => delivery,
            Received::Refused(refused) => return Ok(RabbitMqRead::Refused(refused)),
        };
        let mut gathered = Vec::with_capacity(request.max_messages.get());
        gathered.push(RabbitMqQueueIngestorMessage::new(first));
        Ok(RabbitMqRead::Batch(
            self.gather(request, cancellation, gathered).await,
        ))
    }

    /// Gathers up to the requested maximum after the first delivery, within the batch timeout.
    /// A refusal or a failure ends the batch; the next read hands it over.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "polls the connector-owned consumer stream at its driver \
                                   boundary for the rest of the batch the read gathers")
    )]
    async fn gather(
        &mut self,
        request: IngestorBatchRequest,
        cancellation: &IngestorReadCancellation,
        mut gathered: Vec<RabbitMqQueueIngestorMessage>,
    ) -> IngestorBatch<RabbitMqQueueIngestorMessage> {
        if cancellation.is_cancelled() {
            return IngestorBatch::Interrupted { gathered };
        }
        if request.max_messages.get() == 1 {
            return IngestorBatch::Messages(gathered);
        }
        let Some(batch_timeout) = request.batch_timeout else {
            return IngestorBatch::Messages(gathered);
        };
        let Some(deadline) = Instant::now().checked_add(batch_timeout) else {
            self.failure = Some(Report::new(RabbitMqQueueIngestorError::BatchDeadline));
            return IngestorBatch::Messages(gathered);
        };
        while gathered.len() < request.max_messages.get() {
            nervix_primitives::task::consume_budget().await;
            if cancellation.is_cancelled() {
                return IngestorBatch::Interrupted { gathered };
            }
            let next = cancellation
                .unless_cancelled(nervix_primitives::declare_timer!(
                    cadence,
                    "Batch gather window",
                    timeout_at(deadline, self.stream.next())
                ))
                .await;
            let Some(received) = next else {
                return IngestorBatch::Interrupted { gathered };
            };
            let Ok(received) = received else {
                break;
            };
            match Self::received(received) {
                Ok(Received::Delivery(delivery)) => {
                    gathered.push(RabbitMqQueueIngestorMessage::new(delivery));
                }
                Ok(Received::Refused(refused)) => {
                    self.refused = Some(refused);
                    break;
                }
                Err(failure) => {
                    self.failure = Some(failure);
                    break;
                }
            }
        }
        IngestorBatch::Messages(gathered)
    }

    /// Drains every delivery or oversized refusal already queued in the consumer stream after
    /// `basic.cancel` completed, stopping at the stream's `None` terminator.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "drains the cancelled connector-owned consumer stream until \
                                   its end-of-stream marker so no unread delivery sits in Lapin \
                                   while paused")
    )]
    pub(super) async fn drain_after_cancel(
        mut self,
    ) -> RabbitMqQueueIngestorResult<DrainedConsumer> {
        let mut deliveries = Vec::new();
        let mut refused = Vec::new();
        if let Some(stashed) = self.refused.take() {
            refused.push(*stashed);
        }
        if let Some(failure) = self.failure.take() {
            return Err(failure);
        }
        while let Some(item) = self.stream.next().await {
            nervix_primitives::task::consume_budget().await;
            match Self::received(Some(item))? {
                Received::Delivery(delivery) => deliveries.push(delivery),
                Received::Refused(oversized) => refused.push(*oversized),
            }
        }
        Ok(DrainedConsumer {
            deliveries,
            refused,
        })
    }

    /// What the consumer yielded: a delivery, the refusal Lapin yields in place of a delivery
    /// whose body is larger than the client's `max_message_size`, or the failure of the receive
    /// or the end of the consumer.
    fn received(
        received: Option<Result<Delivery, Error>>,
    ) -> RabbitMqQueueIngestorResult<Received> {
        match received {
            Some(Ok(delivery)) => Ok(Received::Delivery(delivery)),
            Some(Err(cause)) => match cause.kind() {
                ErrorKind::DeliveryTooLarge(refused) => Ok(Received::Refused(refused.clone())),
                _ => Err(BrokerAnswer::cause_beneath(
                    cause,
                    RabbitMqQueueIngestorError::Receive,
                )),
            },
            None => Err(Report::new(RabbitMqQueueIngestorError::ConsumerClosed)),
        }
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests the production batch reader")
)]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "explores production batch interleavings")
)]
mod shuttle_tests;
