//! Per-delivery settlement of one independently acknowledged ingestor batch.
//!
//! Layer: data plane.
//! - **Owns.** Concurrent graph waits, each delivery's confirmation lifetime and unresolved
//!   positions retained after a transport failure.
//! - **Depends on.** The connector contract, the broker loop's typed settlement operations and the
//!   service of the transport while the host takes a delivery in.
//! - **Must not know.** A broker driver, configuration Models, placement or wire formats.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns individual ingestor settlement")
)]

use super::*;

enum DeliveryOutcome {
    Graph {
        outcome: IngestorAcknowledgementOutcome,
        // Kept through the transport operation, including after this root resolved.
        acknowledgement: IngestorBatchAcknowledgement,
    },
    IntakeRefused,
    /// The ingestor stopped before the host took the delivery in, while an earlier delivery of the
    /// batch waited for its `RATE LIMIT` allowance.
    Stopped,
}

struct SettledDelivery {
    index: usize,
    outcome: DeliveryOutcome,
}

pub(super) struct IndividualBatch<P> {
    // The batch is a sequence. An index names exactly the position of its one graph wait;
    // taking it removes it from recovery before the next wait can settle.
    positions: Vec<Option<P>>,
    waits: FuturesUnordered<BoxFuture<'static, SettledDelivery>>,
}

impl<P> IndividualBatch<P>
where
    P: Clone + Send + Sync + 'static,
{
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "ingestor messages lend payloads and metadata while positions are cloned \
                      once into batch-owned recovery storage"
        )
    )]
    pub(super) async fn intake<M>(
        host: &mut IngestorLoopHost,
        messages: Vec<M>,
        timeout: Duration,
        mut transport: HeldTransport<'_>,
    ) -> Self
    where
        M: IngestorMessage<Position = P>,
    {
        let batch = Self {
            positions: messages
                .iter()
                .map(|message| Some(message.position().clone()))
                .collect(),
            waits: FuturesUnordered::new(),
        };
        let deliveries = messages.len();
        for (index, message) in messages.into_iter().enumerate() {
            nervix_primitives::task::consume_budget().await;
            let intake = IngestorIntakeMessage {
                payload: message.payload(),
                metadata: message.metadata(),
            };
            let taken = transport
                .beside(pin!(host.intake_acknowledged(vec![intake])))
                .await;
            match taken {
                Err(error) if error.current_context().stopped() => {
                    // This delivery and every one after it stay unconfirmed, so their transport
                    // presents them again.
                    for stopped in index..deliveries {
                        batch.waits.push(Box::pin(async move {
                            SettledDelivery {
                                index: stopped,
                                outcome: DeliveryOutcome::Stopped,
                            }
                        }));
                    }
                    break;
                }
                Ok(mut acknowledgement) => {
                    batch.waits.push(Box::pin(async move {
                        let outcome = acknowledgement.wait(timeout).await;
                        SettledDelivery {
                            index,
                            outcome: DeliveryOutcome::Graph {
                                outcome,
                                acknowledgement,
                            },
                        }
                    }));
                }
                Err(error) => {
                    host.report_error(format!("{error:#}"));
                    batch.waits.push(Box::pin(async move {
                        SettledDelivery {
                            index,
                            outcome: DeliveryOutcome::IntakeRefused,
                        }
                    }));
                }
            }
        }
        batch
    }

    /// Builds an independently settled batch from already-admitted prefix positions and their
    /// corresponding per-delivery intake outcomes (from a stop-and-return split).
    pub(super) fn from_outcomes(
        positions: Vec<P>,
        outcomes: Vec<IndividualIntakeOutcome>,
        timeout: Duration,
    ) -> Self {
        (positions.len() == outcomes.len())
            .then_some(())
            .assured("individual split intake returns one outcome per consumed position");
        let batch = Self {
            positions: positions.into_iter().map(Some).collect(),
            waits: FuturesUnordered::new(),
        };
        for (index, outcome) in outcomes.into_iter().enumerate() {
            match outcome {
                IndividualIntakeOutcome::Acknowledged(mut acknowledgement) => {
                    batch.waits.push(Box::pin(async move {
                        let outcome = acknowledgement.wait(timeout).await;
                        SettledDelivery {
                            index,
                            outcome: DeliveryOutcome::Graph {
                                outcome,
                                acknowledgement,
                            },
                        }
                    }));
                }
                IndividualIntakeOutcome::IntakeRefused => {
                    batch.waits.push(Box::pin(async move {
                        SettledDelivery {
                            index,
                            outcome: DeliveryOutcome::IntakeRefused,
                        }
                    }));
                }
                IndividualIntakeOutcome::Stopped => {
                    batch.waits.push(Box::pin(async move {
                        SettledDelivery {
                            index,
                            outcome: DeliveryOutcome::Stopped,
                        }
                    }));
                }
            }
        }
        batch
    }

    pub(super) async fn settle<C>(
        mut self,
        connector: &mut C,
        host: &mut IngestorLoopHost,
        settlement: BatchSettlement,
    ) -> BatchDisposition<P>
    where
        C: BrokerIngestorConnector<Position = P>,
    {
        let mut retry: Option<BatchRetry<P>> = None;
        while let Some(delivery) = self.waits.next().await {
            nervix_primitives::task::consume_budget().await;
            let position = self
                .positions
                .get_mut(delivery.index)
                .assured("every completed wait names its index in this batch")
                .take()
                .assured("one wait completes once for each batch position");
            if let Some(positions) = retry
                .as_mut()
                .and_then(|retry| retry.pending_rejection.as_mut())
            {
                positions.push(position);
                match delivery.outcome {
                    DeliveryOutcome::Graph {
                        outcome: IngestorAcknowledgementOutcome::Shutdown,
                        acknowledgement,
                    } => {
                        host.record_acknowledgement(&IngestorAcknowledgementOutcome::Shutdown);
                        let outstanding = positions.len().checked_add(self.waits.len()).assured(
                            "retained positions and pending waits partition the original batch",
                        );
                        host.record_unconfirmed_stop(outstanding);
                        drop(acknowledgement);
                        return BatchDisposition::Shutdown;
                    }
                    DeliveryOutcome::Graph {
                        outcome,
                        acknowledgement,
                    } => {
                        host.record_acknowledgement(&outcome);
                        drop(acknowledgement);
                    }
                    DeliveryOutcome::IntakeRefused => {}
                    DeliveryOutcome::Stopped => {
                        let outstanding = positions.len().checked_add(self.waits.len()).assured(
                            "retained positions and pending waits partition the original batch",
                        );
                        host.record_unconfirmed_stop(outstanding);
                        return BatchDisposition::Shutdown;
                    }
                }
                continue;
            }
            let disposition = match delivery.outcome {
                DeliveryOutcome::Graph {
                    outcome: IngestorAcknowledgementOutcome::Acknowledged,
                    acknowledgement,
                } => {
                    host.record_acknowledgement(&IngestorAcknowledgementOutcome::Acknowledged);
                    let disposition =
                        confirm_batch(connector, host, settlement, vec![position]).await;
                    drop(acknowledgement);
                    disposition
                }
                DeliveryOutcome::Graph {
                    outcome:
                        outcome @ (IngestorAcknowledgementOutcome::Failed { .. }
                        | IngestorAcknowledgementOutcome::TimedOut { .. }),
                    acknowledgement,
                } => {
                    host.record_acknowledgement(&outcome);
                    let disposition =
                        reject_batch(connector, host, settlement, vec![position]).await;
                    drop(acknowledgement);
                    disposition
                }
                DeliveryOutcome::Graph {
                    outcome: IngestorAcknowledgementOutcome::Shutdown,
                    acknowledgement,
                } => {
                    host.record_acknowledgement(&IngestorAcknowledgementOutcome::Shutdown);
                    let outstanding = self.waits.len().checked_add(1).assured(
                        "the completed wait plus pending waits fit the original batch length",
                    );
                    host.record_unconfirmed_stop(outstanding);
                    drop(acknowledgement);
                    return BatchDisposition::Shutdown;
                }
                DeliveryOutcome::IntakeRefused => {
                    reject_batch(connector, host, settlement, vec![position]).await
                }
                DeliveryOutcome::Stopped => {
                    let outstanding = self.waits.len().checked_add(1).assured(
                        "the completed wait plus pending waits fit the original batch length",
                    );
                    host.record_unconfirmed_stop(outstanding);
                    return BatchDisposition::Shutdown;
                }
            };
            match disposition {
                BatchDisposition::Accepted | BatchDisposition::PauseUntil(_) => {}
                // The transport cannot settle the remaining positions. Keep their graph waits
                // owned until they complete before opening a consumer that replays their work.
                BatchDisposition::Retry(mut next) => {
                    if let Some(previous) = retry.take()
                        && let Some(failure) = previous.failure
                    {
                        next.keep_failure(failure);
                    }
                    retry = Some(next);
                }
                BatchDisposition::Shutdown => return BatchDisposition::Shutdown,
            }
        }
        if let Some(retry) = retry {
            BatchDisposition::Retry(retry)
        } else {
            BatchDisposition::Accepted
        }
    }
}
