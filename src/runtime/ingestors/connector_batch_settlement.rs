//! How the broker loop takes in one batch it read and settles the batch's positions on the
//! transport.
//!
//! Layer: data plane.
//!
//! - **Owns.** Counting a batch's raw payloads as read and held, taking the batch in under the
//!   ingestor's acknowledgement mode, which ends the read that returned it, waiting for its
//!   acknowledgement trees, and confirming or rejecting its positions, with what a failed
//!   settlement leaves pending for the loop.
//! - **Depends on.** The connector ingestor contract's batch, positions and settlement calls, the
//!   ingestor host's intake, acknowledgement and transport-settlement reporting, and the service of
//!   the transport while the host takes the batch in.
//! - **Must not know.** A connector driver, the loop's reads, cadence and readiness, or the graph
//!   the batch enters.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "the ingestor driver owns position cloning while this admitted batch retains its \
                  acknowledgement list"
    )
)]
pub(super) async fn handle_batch<C>(
    connector: &mut C,
    host: &mut IngestorLoopHost,
    service: &TransportService,
    policy: BrokerIngestorPolicy,
    retry: IngestorRetryWait,
    messages: Vec<C::Message>,
) -> BatchDisposition<C::Position>
where
    C: BrokerIngestorConnector,
{
    if policy.supports_rate_limit_return {
        return handle_splitting_batch(connector, host, service, policy, retry, messages).await;
    }
    let bytes = raw_payload_bytes(messages.iter().map(|message| message.payload()));
    host.record_read_payloads(messages.len(), bytes);
    // The batch's payloads are held, undecoded, until this batch is settled.
    let _payloads = host.hold_read_payloads(bytes);
    let settlement = BatchSettlement {
        position_class: policy.position_class,
        retry,
    };
    if let (IngestorSettlement::Individual, IngestorAckPolicy::Parallel { timeout, .. }) =
        (C::SETTLEMENT, policy.acknowledgement)
    {
        let transport = service.held(connector, true);
        let batch = IndividualBatch::intake(host, messages, timeout, transport).await;
        host.end_read();
        return batch.settle(connector, host, settlement).await;
    }
    let positions = messages
        .iter()
        .map(|message| message.position().clone())
        .collect::<Vec<_>>();
    let intake_messages = messages
        .iter()
        .map(|message| IngestorIntakeMessage {
            payload: message.payload(),
            metadata: message.metadata(),
        })
        .collect();
    match policy.acknowledgement {
        IngestorAckPolicy::None => {
            let intake = service
                .held(connector, true)
                .beside(pin!(host.intake_unacknowledged(intake_messages)))
                .await;
            host.end_read();
            if let Err(error) = intake {
                if error.current_context().stopped() {
                    settlement.record_unconfirmed_stop(host, positions.len());
                    return BatchDisposition::Shutdown;
                }
                host.report_error(format!("{error:#}"));
                return BatchDisposition::Accepted;
            }
            confirm_batch(connector, host, settlement, positions).await
        }
        IngestorAckPolicy::Sequential { timeout, .. }
        | IngestorAckPolicy::Parallel { timeout, .. } => {
            let intake = service
                .held(connector, true)
                .beside(pin!(host.intake_acknowledged(intake_messages)))
                .await;
            host.end_read();
            let acknowledgement = match intake {
                Ok(acknowledgement) => acknowledgement,
                Err(error) => {
                    if error.current_context().stopped() {
                        settlement.record_unconfirmed_stop(host, positions.len());
                        return BatchDisposition::Shutdown;
                    }
                    host.report_error(format!("{error:#}"));
                    return reject_batch(connector, host, settlement, positions).await;
                }
            };
            settle_acknowledged_batch(
                connector,
                host,
                settlement,
                acknowledgement,
                timeout,
                positions,
            )
            .await
        }
    }
}

/// Waits for an acknowledged batch's acknowledgement trees, then confirms or rejects its
/// positions on the transport.
///
/// The batch's work stays outstanding for drains and ownership handoffs until `acknowledgement`
/// drops, so it drops only once the ingestor has settled the positions. A stop that arrives before
/// every tree resolved leaves the positions unconfirmed, which the host reports.
async fn settle_acknowledged_batch<C>(
    connector: &mut C,
    host: &mut IngestorLoopHost,
    settlement: BatchSettlement,
    mut acknowledgement: IngestorBatchAcknowledgement,
    timeout: Duration,
    positions: Vec<C::Position>,
) -> BatchDisposition<C::Position>
where
    C: BrokerIngestorConnector,
{
    let outcome = acknowledgement.wait(timeout).await;
    host.record_acknowledgement(&outcome);
    let disposition = match outcome {
        IngestorAcknowledgementOutcome::Acknowledged => {
            confirm_batch(connector, host, settlement, positions).await
        }
        IngestorAcknowledgementOutcome::Failed { .. }
        | IngestorAcknowledgementOutcome::TimedOut { .. } => {
            reject_batch(connector, host, settlement, positions).await
        }
        IngestorAcknowledgementOutcome::Shutdown => {
            settlement.record_unconfirmed_stop(host, positions.len());
            BatchDisposition::Shutdown
        }
    };
    drop(acknowledgement);
    disposition
}

/// Confirms `positions` on the transport, which is the progress the host reports.
///
/// A confirmation that fails is the ingestor's transient status until a later one succeeds, and
/// the positions are rejected for their position class to handle.
pub(super) async fn confirm_batch<C>(
    connector: &mut C,
    host: &mut IngestorLoopHost,
    settlement: BatchSettlement,
    positions: Vec<C::Position>,
) -> BatchDisposition<C::Position>
where
    C: BrokerIngestorConnector,
{
    let started_at = Instant::now();
    let confirmed = connector.acknowledge(&positions).await;
    host.record_transport_settlement(
        IngestorSettlementOperation::Acknowledge,
        IngestorSettlementOutcome::from(&confirmed),
        started_at.elapsed(),
    );
    let Err(error) = confirmed else {
        host.clear_transient_error();
        return BatchDisposition::Accepted;
    };
    settlement.record_failure(host, &error);
    let mut retry = reject_positions(connector, host, settlement, positions).await;
    retry.keep_failure(error);
    BatchDisposition::Retry(retry)
}

/// Rejects `positions` so the ingestor presents them again, and decides by the ingestor's position
/// class what a rejection that failed leaves pending.
///
/// A rejection that fails is the ingestor's transient status, as a confirmation that fails is,
/// until a later confirmation succeeds.
pub(super) async fn reject_batch<C>(
    connector: &mut C,
    host: &mut IngestorLoopHost,
    settlement: BatchSettlement,
    positions: Vec<C::Position>,
) -> BatchDisposition<C::Position>
where
    C: BrokerIngestorConnector,
{
    BatchDisposition::Retry(reject_positions(connector, host, settlement, positions).await)
}

async fn reject_positions<C>(
    connector: &mut C,
    host: &mut IngestorLoopHost,
    settlement: BatchSettlement,
    positions: Vec<C::Position>,
) -> BatchRetry<C::Position>
where
    C: BrokerIngestorConnector,
{
    let started_at = Instant::now();
    let rejected = connector.reject(&positions).await;
    host.record_transport_settlement(
        IngestorSettlementOperation::Reject,
        IngestorSettlementOutcome::from(&rejected),
        started_at.elapsed(),
    );
    let mut retry = BatchRetry {
        pending_rejection: None,
        pending_return: None,
        failure: None,
    };
    if let Err(error) = rejected {
        settlement.record_failure(host, &error);
        retry.keep_failure(error);
        // An ingestor without positions has nothing a later rejection could name.
        if settlement.position_class != PositionClass::None {
            retry.pending_rejection = Some(positions);
        }
    }
    retry
}

/// How the consumed prefix of a split read should be settled on the transport.
enum SplitPrefixSettlement {
    /// No messages were consumed before the first `PAUSE` refusal.
    None,
    /// Confirm the consumed prefix (`acknowledge`), falling back to rejecting it on error.
    Confirm,
    /// Reject the consumed prefix because its downstream acknowledgement failed or timed out.
    Reject,
}

/// Handles one read batch for an entity that returns excess records unconsumed on `RATE LIMIT …
/// PAUSE`: releases returned payload bytes immediately after intake, settles only the accepted and
/// skipped prefix, returns the paused suffix via [`BrokerIngestorConnector::return_positions`],
/// and never acknowledges or rejects returned positions.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "the ingestor driver owns position cloning while this admitted batch separates \
                  its settled prefix from its returned suffix"
    )
)]
async fn handle_splitting_batch<C>(
    connector: &mut C,
    host: &mut IngestorLoopHost,
    service: &TransportService,
    policy: BrokerIngestorPolicy,
    retry: IngestorRetryWait,
    messages: Vec<C::Message>,
) -> BatchDisposition<C::Position>
where
    C: BrokerIngestorConnector,
{
    let bytes = raw_payload_bytes(messages.iter().map(|message| message.payload()));
    host.record_read_payloads(messages.len(), bytes);
    let held_payloads = host.hold_read_payloads(bytes);
    let settlement = BatchSettlement {
        position_class: policy.position_class,
        retry,
    };
    if let (IngestorSettlement::Individual, IngestorAckPolicy::Parallel { timeout, .. }) =
        (C::SETTLEMENT, policy.acknowledgement)
    {
        return handle_individual_splitting_batch(
            connector,
            host,
            service,
            settlement,
            timeout,
            messages,
            held_payloads,
        )
        .await;
    }
    let mut positions = messages
        .iter()
        .map(|message| message.position().clone())
        .collect::<Vec<_>>();
    let intake_messages = messages
        .iter()
        .map(|message| IngestorIntakeMessage {
            payload: message.payload(),
            metadata: message.metadata(),
        })
        .collect();
    match policy.acknowledgement {
        IngestorAckPolicy::None => {
            let intake = service
                .held(connector, true)
                .beside(pin!(host.intake_unacknowledged_splitting(intake_messages)))
                .await;
            host.end_read();
            drop(messages);
            drop(held_payloads);
            let split = match intake {
                Ok(split) => split,
                Err(error) => {
                    if error.current_context().stopped() {
                        settlement.record_unconfirmed_stop(host, positions.len());
                        return BatchDisposition::Shutdown;
                    }
                    host.report_error(format!("{error:#}"));
                    return BatchDisposition::Accepted;
                }
            };
            let returned = positions.split_off(split.consumed);
            let mode = if positions.is_empty() {
                SplitPrefixSettlement::None
            } else {
                SplitPrefixSettlement::Confirm
            };
            settle_split_batch(
                connector,
                host,
                settlement,
                positions,
                returned,
                split.pause_until,
                mode,
                None,
            )
            .await
        }
        IngestorAckPolicy::Sequential { timeout, .. }
        | IngestorAckPolicy::Parallel { timeout, .. } => {
            let intake = service
                .held(connector, true)
                .beside(pin!(host.intake_acknowledged_splitting(intake_messages)))
                .await;
            host.end_read();
            drop(messages);
            drop(held_payloads);
            let SplitAcknowledgedIntake {
                split,
                acknowledgement,
            } = match intake {
                Ok(intake) => intake,
                Err(error) => {
                    if error.current_context().stopped() {
                        settlement.record_unconfirmed_stop(host, positions.len());
                        return BatchDisposition::Shutdown;
                    }
                    host.report_error(format!("{error:#}"));
                    return reject_batch(connector, host, settlement, positions).await;
                }
            };
            let returned = positions.split_off(split.consumed);
            match acknowledgement {
                Some(mut acknowledgement) => {
                    let outcome = acknowledgement.wait(timeout).await;
                    host.record_acknowledgement(&outcome);
                    let mode = match outcome {
                        IngestorAcknowledgementOutcome::Acknowledged => {
                            SplitPrefixSettlement::Confirm
                        }
                        IngestorAcknowledgementOutcome::Failed { .. }
                        | IngestorAcknowledgementOutcome::TimedOut { .. } => {
                            SplitPrefixSettlement::Reject
                        }
                        IngestorAcknowledgementOutcome::Shutdown => {
                            settlement.record_unconfirmed_stop(host, positions.len());
                            drop(acknowledgement);
                            return BatchDisposition::Shutdown;
                        }
                    };
                    settle_split_batch(
                        connector,
                        host,
                        settlement,
                        positions,
                        returned,
                        split.pause_until,
                        mode,
                        Some(acknowledgement),
                    )
                    .await
                }
                None => {
                    settle_split_batch(
                        connector,
                        host,
                        settlement,
                        positions,
                        returned,
                        split.pause_until,
                        SplitPrefixSettlement::None,
                        None,
                    )
                    .await
                }
            }
        }
    }
}

/// Settles `prefix` (if any) on the transport and returns `returned` (if any) unconsumed.
///
/// When `prefix` is confirmed, confirmation runs first and its acknowledgement guard drops before
/// `return_positions` runs so the pause never delays settlement of accepted messages. When `prefix`
/// is rejected (or confirmation fails), `return_positions` runs before `reject(&prefix)` so any
/// partition present in both ends rewound to its earlier prefix position rather than the later
/// returned position.
#[expect(
    clippy::too_many_arguments,
    reason = "coordinating prefix settlement, returned suffix, pause deadline and acknowledgement \
              guard keeps every ownership transition in one place"
)]
async fn settle_split_batch<C>(
    connector: &mut C,
    host: &mut IngestorLoopHost,
    settlement: BatchSettlement,
    prefix: Vec<C::Position>,
    returned: Vec<C::Position>,
    pause_until: Option<Instant>,
    mode: SplitPrefixSettlement,
    acknowledgement: Option<IngestorBatchAcknowledgement>,
) -> BatchDisposition<C::Position>
where
    C: BrokerIngestorConnector,
{
    match mode {
        SplitPrefixSettlement::None => {
            drop(acknowledgement);
        }
        SplitPrefixSettlement::Confirm => {
            let started_at = Instant::now();
            let confirmed = connector.acknowledge(&prefix).await;
            host.record_transport_settlement(
                IngestorSettlementOperation::Acknowledge,
                IngestorSettlementOutcome::from(&confirmed),
                started_at.elapsed(),
            );
            match confirmed {
                Ok(()) => {
                    host.clear_transient_error();
                    drop(acknowledgement);
                }
                Err(error) => {
                    settlement.record_failure(host, &error);
                    let return_retry =
                        return_suffix_positions(connector, host, settlement, returned).await;
                    let mut prefix_retry =
                        reject_positions(connector, host, settlement, prefix).await;
                    prefix_retry.keep_failure(error);
                    if let Some(return_retry) = return_retry {
                        prefix_retry.pending_return = return_retry.pending_return;
                        if let Some(return_error) = return_retry.failure {
                            prefix_retry.keep_failure(return_error);
                        }
                    }
                    drop(acknowledgement);
                    return BatchDisposition::Retry(prefix_retry);
                }
            }
        }
        SplitPrefixSettlement::Reject => {
            let return_retry = return_suffix_positions(connector, host, settlement, returned).await;
            let mut prefix_retry = reject_positions(connector, host, settlement, prefix).await;
            if let Some(return_retry) = return_retry {
                prefix_retry.pending_return = return_retry.pending_return;
                if let Some(return_error) = return_retry.failure {
                    prefix_retry.keep_failure(return_error);
                }
            }
            drop(acknowledgement);
            return BatchDisposition::Retry(prefix_retry);
        }
    }

    if let Some(retry) = return_suffix_positions(connector, host, settlement, returned).await {
        return BatchDisposition::Retry(retry);
    }
    match pause_until {
        Some(until) => BatchDisposition::PauseUntil(until),
        None => BatchDisposition::Accepted,
    }
}

/// Handles one independently settled `ACK PARALLEL` batch for an entity that returns excess
/// records unconsumed on `RATE LIMIT … PAUSE`: releases returned payload bytes immediately,
/// returns the paused suffix via [`BrokerIngestorConnector::return_positions`] so only accepted
/// deliveries stay pending on the broker while in the graph, and settles each consumed delivery
/// independently through [`IndividualBatch`].
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "the ingestor driver owns position cloning while this admitted batch separates \
                  its independently settled prefix from its returned suffix"
    )
)]
async fn handle_individual_splitting_batch<C>(
    connector: &mut C,
    host: &mut IngestorLoopHost,
    service: &TransportService,
    settlement: BatchSettlement,
    timeout: Duration,
    messages: Vec<C::Message>,
    held_payloads: Option<nervix_execution::HeldBytes>,
) -> BatchDisposition<C::Position>
where
    C: BrokerIngestorConnector,
{
    let mut positions = messages
        .iter()
        .map(|message| message.position().clone())
        .collect::<Vec<_>>();
    let intake_messages = messages
        .iter()
        .map(|message| IngestorIntakeMessage {
            payload: message.payload(),
            metadata: message.metadata(),
        })
        .collect();
    let intake = service
        .held(connector, true)
        .beside(pin!(
            host.intake_acknowledged_individual_splitting(intake_messages)
        ))
        .await;
    host.end_read();
    drop(messages);
    drop(held_payloads);
    let SplitIndividualIntake { split, outcomes } = match intake {
        Ok(intake) => intake,
        Err(error) => {
            if error.current_context().stopped() {
                settlement.record_unconfirmed_stop(host, positions.len());
                return BatchDisposition::Shutdown;
            }
            host.report_error(format!("{error:#}"));
            return reject_batch(connector, host, settlement, positions).await;
        }
    };
    let returned = positions.split_off(split.consumed);
    let stopped = outcomes
        .iter()
        .any(|outcome| matches!(outcome, IndividualIntakeOutcome::Stopped));
    let return_retry = if stopped {
        None
    } else {
        return_suffix_positions(connector, host, settlement, returned).await
    };
    if positions.is_empty() {
        return match return_retry {
            Some(retry) => BatchDisposition::Retry(retry),
            None => match split.pause_until {
                Some(until) => BatchDisposition::PauseUntil(until),
                None => BatchDisposition::Accepted,
            },
        };
    }
    let batch = IndividualBatch::from_outcomes(positions, outcomes, timeout);
    match batch.settle(connector, host, settlement).await {
        BatchDisposition::Shutdown => BatchDisposition::Shutdown,
        BatchDisposition::Retry(mut prefix_retry) => {
            if let Some(return_retry) = return_retry {
                prefix_retry.pending_return = return_retry.pending_return;
                if let Some(return_error) = return_retry.failure {
                    prefix_retry.keep_failure(return_error);
                }
            }
            BatchDisposition::Retry(prefix_retry)
        }
        BatchDisposition::Accepted | BatchDisposition::PauseUntil(_) => match return_retry {
            Some(retry) => BatchDisposition::Retry(retry),
            None => match split.pause_until {
                Some(until) => BatchDisposition::PauseUntil(until),
                None => BatchDisposition::Accepted,
            },
        },
    }
}

/// Calls [`BrokerIngestorConnector::return_positions`] for a non-empty returned suffix and drops
/// the positions immediately once answered. On failure, records the transport failure and retains
/// `pending_return` for replayable transports without treating the return as a rejection.
async fn return_suffix_positions<C>(
    connector: &mut C,
    host: &mut IngestorLoopHost,
    settlement: BatchSettlement,
    returned: Vec<C::Position>,
) -> Option<BatchRetry<C::Position>>
where
    C: BrokerIngestorConnector,
{
    if returned.is_empty() {
        return None;
    }
    let count = returned.len();
    match connector.return_positions(&returned).await {
        Ok(()) => {
            host.record_rate_limit_returned(count);
            drop(returned);
            None
        }
        Err(error) => {
            settlement.record_failure(host, &error);
            let mut retry = BatchRetry {
                pending_rejection: None,
                pending_return: None,
                failure: None,
            };
            retry.keep_failure(error);
            if settlement.position_class == PositionClass::Replayable {
                retry.pending_return = Some(returned);
            }
            Some(retry)
        }
    }
}
