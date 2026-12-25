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
