//! The broker loop's read of one batch, which the host may interrupt but never abandons, and the
//! hold before it while the unit's `RATE LIMIT` allowance has no room.
//!
//! Layer: data plane.
//!
//! - **Owns.** Waiting on one broker read, flushing the ingest group while the read waits,
//!   cancelling the read when a quiesce change, a stop or a flush that has to wait needs the loop
//!   back, and telling the loop how the read ended, which decides whether a retry delay still
//!   applies after it. Holding the loop back before a read until the allowance returns, on the
//!   boundary's timer, with the same flush, quiesce and stop handling.
//! - **Depends on.** The connector ingestor contract, the flush, quiesce and stop signals of the
//!   ingestor host, and the service of a held transport.
//! - **Must not know.** A broker driver, or how the loop takes in a batch and settles its
//!   positions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{future, num::NonZeroUsize, pin::pin};

use nervix_connector::{IngestorReadCancellation, IngestorResult};

use super::*;

/// How a broker read ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReadEnd {
    /// The read returned without the host cancelling it.
    Returned,
    /// The host cancelled the read because the ingestor stops. The loop ends once it has taken in
    /// what the read returned.
    Stopping,
    /// The host cancelled the read because the ingestor's quiesce state changed, or its stop
    /// signal changed without stopping it. The loop takes in what the read returned and starts its
    /// next turn at once, which observes the new state.
    Restarting,
    /// The host cancelled the read because a flush that fell due during it had to wait, and the
    /// transport's session goes on only while the loop drives it. The flush is done. The loop takes
    /// in what the read returned and goes on as after any read.
    GaveWay,
}

impl ReadEnd {
    /// Whether the host cancelled the read.
    fn cancelled(self) -> bool {
        match self {
            Self::Returned => false,
            Self::Stopping | Self::Restarting | Self::GaveWay => true,
        }
    }

    pub(super) fn stops(self) -> bool {
        match self {
            Self::Stopping => true,
            Self::Returned | Self::Restarting | Self::GaveWay => false,
        }
    }

    /// Waits out `delay` before the loop's next read, and returns whether the loop goes on.
    ///
    /// The stop or quiesce change that ended a cancelled read would have ended this wait too, so
    /// after one the loop stops, or starts its next turn, at once. A loop that is told to stop by
    /// then starts no turn, however its read ended.
    pub(super) async fn wait_for_retry(
        self,
        transport: HeldTransport<'_>,
        host: &mut IngestorLoopHost,
        shutdown: &mut watch::Receiver<bool>,
        delay: Duration,
    ) -> bool {
        match self {
            Self::Returned | Self::GaveWay => {
                nervix_primitives::declare_timer!(
                    retry,
                    "Spaces another attempt after a failed broker read or settlement",
                    setting = "RETRY POLICY BACKOFF, MAX or connector-reconnect-initial-delay, connector-reconnect-max-delay" => wait_for_retry(transport, host, shutdown, delay)
                )
                .await
            }
            Self::Stopping => false,
            // The stop can follow the change that cancelled the read, while the loop handles what
            // that read returned.
            Self::Restarting => !*shutdown.borrow(),
        }
    }
}

/// What one broker read returned, and how it ended.
pub(super) struct BrokerRead<M> {
    pub(super) batch: IngestorResult<IngestorBatch<M>>,
    pub(super) end: ReadEnd,
}

/// What the loop does with a read once it returned.
pub(super) enum ReadOutcome<M> {
    /// The messages to take in: none when the ingestor returned an empty batch, a cancelled read
    /// had gathered nothing, or the ingestor dropped what it read for its size.
    TakeIn(Vec<M>),
    ResumeRequired,
    Closed,
    Failed(Report<IngestorError>),
}

impl<M> ReadOutcome<M> {
    fn has_messages(&self) -> bool {
        match self {
            Self::TakeIn(messages) => !messages.is_empty(),
            Self::ResumeRequired | Self::Closed | Self::Failed(_) => false,
        }
    }
}

impl<M> BrokerRead<M> {
    /// What the loop does with this read. A batch the ingestor contract forbids, an empty one or an
    /// interruption the host did not ask for, is reported, and what it carries is still taken in.
    /// Payloads the ingestor dropped for their size are counted, and the loop reads again.
    ///
    /// A read that leaves nothing to take in ends here, before the loop waits for anything else. One
    /// that returned messages goes on until the host took them in.
    pub(super) fn into_outcome(self, host: &mut IngestorLoopHost) -> ReadOutcome<M> {
        let outcome = match &self.batch {
            Ok(IngestorBatch::Messages(messages)) if !messages.is_empty() => {
                IngestorReadOutcome::Delivered
            }
            Ok(IngestorBatch::Interrupted { .. }) => IngestorReadOutcome::Interrupted,
            Err(_) => IngestorReadOutcome::Failed,
            Ok(_) => IngestorReadOutcome::Empty,
        };
        host.record_read(outcome);
        let outcome = match self.batch {
            Ok(IngestorBatch::Messages(messages)) => {
                if messages.is_empty() {
                    host.report_error("ingestor returned an empty message batch".to_string());
                }
                ReadOutcome::TakeIn(messages)
            }
            Ok(IngestorBatch::Interrupted { gathered }) => {
                if !self.end.cancelled() {
                    host.report_error(
                        "ingestor interrupted a read the host did not cancel".to_string(),
                    );
                }
                ReadOutcome::TakeIn(gathered)
            }
            Ok(IngestorBatch::Oversized { payloads }) => {
                host.record_oversized_payloads(payloads);
                ReadOutcome::TakeIn(Vec::new())
            }
            Ok(IngestorBatch::OversizedRejection(error)) => {
                host.record_oversized_payloads(NonZeroUsize::MIN);
                host.report_oversized_rejection(&error);
                ReadOutcome::TakeIn(Vec::new())
            }
            Ok(IngestorBatch::ResumeRequired) => ReadOutcome::ResumeRequired,
            Ok(IngestorBatch::Closed) => ReadOutcome::Closed,
            Err(error) => ReadOutcome::Failed(error),
        };
        if !outcome.has_messages() {
            host.end_read();
        }
        outcome
    }
}

/// What needs the loop back before a read returned.
enum ReadInterruption<'h> {
    /// The loop acts on the stop or the quiesce change that ends the read this way.
    Loop(ReadEnd),
    /// A flush that fell due has to wait. It has begun, and the rows of the open group are in it.
    Flush(BoxFuture<'h, ()>),
}

/// Reads the next batch from `connector` and awaits the read to completion, handing the read the
/// instance's `connector_host`.
///
/// A flush that falls due while the read waits needs nothing from the ingestor, so the host flushes
/// and keeps waiting. Only a transport whose session the loop has to drive cannot stay in its read
/// while a flush waits: nothing would service the session, so the host cancels the read, and
/// `service` services the transport until the flush is done. A quiesce change or a stop needs the
/// loop back too. The host still awaits every read it cancelled, so every message the ingestor
/// already took from its transport reaches the loop rather than being dropped with the read.
pub(super) async fn read_batch<C>(
    connector: &mut C,
    host: &mut IngestorLoopHost,
    connector_host: &IngestorHost,
    service: &TransportService,
    shutdown: &mut watch::Receiver<bool>,
    request: IngestorBatchRequest,
) -> BrokerRead<C::Message>
where
    C: BrokerIngestorConnector,
{
    let serviced = connector.hold_maintenance().is_some();
    let (batch, unfinished_flush) = {
        let cancellation = IngestorReadCancellation::new();
        let mut read = pin!(connector.next_batch(connector_host, request, &cancellation));
        let interruption = loop {
            nervix_primitives::task::consume_budget().await;
            let next_flush = host.next_flush();
            nervix_primitives::select! {
                batch = &mut read => {
                    return BrokerRead {
                        batch,
                        end: ReadEnd::Returned,
                    };
                }
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break ReadInterruption::Loop(ReadEnd::Stopping);
                    }
                    break ReadInterruption::Loop(ReadEnd::Restarting);
                }
                () = host.wait_for_quiesce_change() => {
                    break ReadInterruption::Loop(ReadEnd::Restarting);
                }
                () = wait_for_flush(next_flush) => {}
            }
            if !serviced {
                flush_for_lifecycle(host).await;
                continue;
            }
            // Most flushes hand their rows on at once, and the read goes on.
            let mut flush: BoxFuture<'_, ()> = Box::pin(flush_for_lifecycle(host));
            if futures_util::poll!(flush.as_mut()).is_pending() {
                break ReadInterruption::Flush(flush);
            }
        };
        cancellation.cancel();
        let mut flush = match interruption {
            ReadInterruption::Loop(end) => {
                let batch = read.await;
                return BrokerRead { batch, end };
            }
            ReadInterruption::Flush(flush) => flush,
        };
        let mut flushing = true;
        let batch = loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                batch = &mut read => break batch,
                () = &mut flush, if flushing => flushing = false,
            }
        };
        (batch, flushing.then_some(flush))
    };
    if let Some(mut flush) = unfinished_flush {
        service.held(connector, true).beside(flush.as_mut()).await;
    }
    BrokerRead {
        batch,
        end: ReadEnd::GaveWay,
    }
}

/// How a hold before a read ended.
pub(super) enum AllowanceHoldEnd {
    /// The allowance returns now. The loop starts its next turn, which asks for its budget again.
    Returned,
    /// The ingestor's quiesce state changed, or its stop signal changed without stopping it. The
    /// loop starts its next turn at once, which observes the new state and holds again while the
    /// allowance still has no room.
    Restarting,
    /// The ingestor stops.
    Stopping,
    /// The connector reported a failure while servicing the held transport.
    Failed(Report<IngestorError>),
}

/// What ended one wait of a hold before the allowance returned.
enum HoldInterruption {
    Flush,
    Restart,
    Stop,
    Failed(Report<IngestorError>),
}

/// Holds the loop back before its next read until `until`, when the unit's `RATE LIMIT` allowance
/// has room for a payload again, so the transport keeps what the allowance cannot admit yet.
///
/// The hold is a deadline on the boundary's timer, after which the loop asks its budget again. A
/// flush that falls due meanwhile needs nothing from the ingestor, so the host flushes and keeps
/// holding. The connector services its `transport` without taking a record meanwhile, during a
/// flush too. A quiesce change or a stop needs the loop back and ends the hold. The host counts
/// every hold and how long it lasted.
pub(super) async fn hold_for_allowance(
    mut transport: HeldTransport<'_>,
    host: &mut IngestorLoopHost,
    shutdown: &mut watch::Receiver<bool>,
    until: Instant,
) -> AllowanceHoldEnd {
    let started = Instant::now();
    host.record_rate_limit_hold_started();
    let end = loop {
        nervix_primitives::task::consume_budget().await;
        let next_flush = host.next_flush();
        let interrupted = async {
            nervix_primitives::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        HoldInterruption::Stop
                    } else {
                        HoldInterruption::Restart
                    }
                }
                () = host.wait_for_quiesce_change() => HoldInterruption::Restart,
                () = wait_for_flush(next_flush) => HoldInterruption::Flush,
                error = transport.maintain(until) => HoldInterruption::Failed(error),
            }
        };
        match nervix_primitives::declare_timer!(
            pacing,
            "Hold the broker loop before a read",
            timeout_at(until, interrupted)
        )
        .await
        {
            Err(_) => break AllowanceHoldEnd::Returned,
            Ok(HoldInterruption::Restart) => break AllowanceHoldEnd::Restarting,
            Ok(HoldInterruption::Stop) => break AllowanceHoldEnd::Stopping,
            Ok(HoldInterruption::Flush) => transport.flush(host).await,
            Ok(HoldInterruption::Failed(error)) => break AllowanceHoldEnd::Failed(error),
        }
    };
    host.record_rate_limit_hold_ended(started.elapsed());
    end
}

pub(super) async fn wait_for_flush(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => {
            nervix_primitives::declare_timer!(
                cadence,
                "Idle close of an ingest group",
                sleep_until(deadline)
            )
            .await
        }
        None => future::pending().await,
    }
}
