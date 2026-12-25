//! Keeping an ingestor's transport serviced while the broker loop waits for a step of its host.
//!
//! Layer: data plane.
//!
//! - **Owns.** Running one step of the host, such as an intake, a replay or a flush, to its end
//!   while the transport's session is serviced beside it, which transports have a session the loop
//!   must drive, and the cadence a failed service starts again on.
//! - **Depends on.** The connector contract's session control, the reports the host hands the loop
//!   and the ingestor's retry cadence.
//! - **Must not know.** A connector driver, what a step does or why it waits, or how the loop
//!   reads.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::future;

use nervix_connector::{IngestorReadHold, IngestorTransportReports};

use super::*;

/// Services the transport of one ingestor instance while its loop waits for its host.
///
/// The loop reads nothing while a step of the host runs, and a step waits for as long as a
/// data-path permit, memory or the relay a route writes into is taken. A session that goes on only
/// while the ingestor attends to it, as a Kafka group member's or a WebSocket client's does, would
/// end meanwhile.
pub(super) struct TransportService {
    reports: Box<dyn IngestorTransportReports>,
    /// The cadence a failed service starts again on, at its start. Each step grows a copy.
    retry: IngestorRetryCadence,
}

impl TransportService {
    pub(super) fn new(
        reports: Box<dyn IngestorTransportReports>,
        retry: IngestorRetryCadence,
    ) -> Self {
        Self { reports, retry }
    }

    /// The transport of `connector` while the loop waits. Only a transport the loop has made
    /// `ready`, and that needs no resume since, has a session to service.
    pub(super) fn held<'h, C>(&'h self, connector: &'h mut C, ready: bool) -> HeldTransport<'h>
    where
        C: BrokerIngestorConnector,
    {
        if !ready || connector.needs_resume() {
            return HeldTransport::Unattended;
        }
        match connector.hold_maintenance() {
            Some(session) => HeldTransport::Serviced {
                service: self,
                session,
            },
            None => HeldTransport::Unattended,
        }
    }
}

/// An ingestor's transport while its loop waits.
pub(super) enum HeldTransport<'h> {
    /// The transport goes on by itself, or the loop has yet to resume it.
    Unattended,
    /// The transport's session goes on only while the loop drives it.
    Serviced {
        service: &'h TransportService,
        session: &'h mut dyn IngestorReadHold,
    },
}

impl HeldTransport<'_> {
    /// Runs `step`, which has the host, to its end while servicing the transport.
    ///
    /// A failure the connector reports while servicing judged nothing of the step: it is reported
    /// as an ingestor error and shown with the wait before the next service, which the ingestor's
    /// retry cadence gives. Only the step ends the wait. It stays where its caller pinned it, so it
    /// is stored once whether or not the transport has a session.
    pub(super) async fn beside<T>(
        &mut self,
        mut step: Pin<&mut (impl Future<Output = T> + ?Sized)>,
    ) -> T {
        let Self::Serviced { service, session } = self else {
            return step.await;
        };
        let mut retry = service.retry.clone();
        let mut retry_after = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let session: &mut dyn IngestorReadHold = &mut **session;
            let servicing = async move {
                if let Some(delay) = retry_after {
                    nervix_primitives::declare_timer!(retry, "Re-service a held transport after a failure", setting = "RETRY POLICY BACKOFF, MAX or connector-reconnect-initial-delay, connector-reconnect-max-delay" => sleep(delay)).await;
                }
                session.maintain(None).await
            };
            nervix_primitives::select! {
                biased;
                output = step.as_mut() => return output,
                failure = servicing => {
                    let delay = retry.take_wait().after(&failure);
                    service.reports.record_failed_service(&failure, delay);
                    retry_after = Some(delay);
                }
            }
        }
    }

    /// Hands the rows of the open ingest group on, to the end of the flush.
    pub(super) async fn flush(&mut self, host: &mut IngestorLoopHost) {
        self.beside(pin!(flush_for_lifecycle(host))).await;
    }

    /// Services the transport for a hold of the loop that ends at `until`, and returns the failure
    /// its connector reported. A transport that needs no attention only waits.
    pub(super) async fn maintain(&mut self, until: Instant) -> Report<IngestorError> {
        match self {
            Self::Unattended => future::pending().await,
            Self::Serviced { session, .. } => session.maintain(Some(until)).await,
        }
    }
}

#[cfg(test)]
#[path = "connector_transport_service_tests.rs"]
pub(super) mod tests;
