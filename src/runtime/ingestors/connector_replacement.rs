//! An ingestor's broker listener while its graph execution is being replaced.
//!
//! Layer: data plane.
//!
//! - **Owns.** The exclusive transfer of a live listener and the reads that keep filling the
//!   ingestor's existing pause buffer while no graph execution can take them.
//! - **Depends on.** The broker read and cancellation contract and the unit's quiesce control.
//! - **Must not know.** Placement, the graph's routes, or how they decode the retained payloads.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{any::Any, fmt};

use nervix_connector::IngestorReadCancellation;
use nervix_primitives::{
    sync::{blocking::Mutex, oneshot},
    task::JoinHandle,
};

use super::{super::ListenerReplacementCompatibility, *};

/// A listener transfer is requested only for units that will start another copy on this node.
/// The retiring copy installs the listener before it returns, so the next copy takes the only
/// owner. Termination closes the offer even if the next copy never starts.
#[derive(Default)]
pub(in crate::runtime) struct BrokerListenerReplacement {
    state: Mutex<ReplacementState>,
}

impl fmt::Debug for BrokerListenerReplacement {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BrokerListenerReplacement")
            .finish_non_exhaustive()
    }
}

#[derive(Default)]
struct ReplacementState {
    requested: Option<IngestQuiesceMode>,
    terminated: bool,
    listener: Option<PausedBrokerListener>,
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "the unit transfers or retires its listener when a graph copy stops or starts"
    )
)]
impl BrokerListenerReplacement {
    pub(in crate::runtime) fn request(&self, mode: IngestQuiesceMode) {
        self.state.lock().requested = Some(mode);
    }

    pub(in crate::runtime) fn retains_listener(&self) -> bool {
        self.state.lock().listener.is_some()
    }

    fn take_request(&self) -> Option<IngestQuiesceMode> {
        self.state.lock().requested.take()
    }

    fn take(&self) -> Option<PausedBrokerListener> {
        let mut state = self.state.lock();
        state.requested = None;
        state.listener.take()
    }

    /// Before any replacement even opens a connector, retire a listener from an earlier
    /// installation if that installation is incompatible with the one being started.
    pub(in crate::runtime) async fn close_if_changed(
        &self,
        source: Option<&IngestorConnectorPlan>,
    ) -> bool {
        let old = self.state.lock().listener.take_if(|listener| {
            source.is_none_or(|next| {
                listener.source.listener_replacement_compatibility(next)
                    == ListenerReplacementCompatibility::Incompatible
            })
        });
        if let Some(listener) = old {
            listener.close().await;
            return true;
        }
        false
    }

    fn park<C: BrokerIngestorConnector>(
        &self,
        source: IngestorConnectorPlan,
        connection: BrokerConnection<C>,
        intake: PausedBrokerIntake,
    ) -> Option<BrokerConnection<C>> {
        let mut state = self.state.lock();
        if state.terminated || state.listener.is_some() {
            return Some(connection);
        }
        let (end, disposition) = oneshot::channel();
        state.listener = Some(PausedBrokerListener {
            source,
            end,
            task: nervix_primitives::task::spawn(paused_broker(connection, intake, disposition)),
        });
        None
    }

    pub(in crate::runtime) fn terminate(&self) -> impl Future<Output = ()> + use<> {
        let listener = {
            let mut state = self.state.lock();
            state.terminated = true;
            state.requested = None;
            state.listener.take()
        };
        async move {
            if let Some(listener) = listener {
                listener.close().await;
            }
        }
    }
}

pub(super) struct PausedBrokerListener {
    source: IngestorConnectorPlan,
    end: oneshot::Sender<ListenerEnd>,
    task: JoinHandle<Option<Box<dyn Any + Send>>>,
}

#[derive(PartialEq, Eq)]
enum ListenerEnd {
    Reuse,
    DrainAndClose,
    Close,
}

impl PausedBrokerListener {
    async fn end(self, end: ListenerEnd) -> Option<Box<dyn Any + Send>> {
        // An ended listener may already have dropped the signal. Its result still records
        // whether its transport can be taken over.
        self.end
            .send(end)
            .discarded("a listener that already ended has no signal receiver");
        self.task.await.ok().flatten()
    }

    pub(super) async fn drain_and_close(self) {
        self.end(ListenerEnd::DrainAndClose)
            .await
            .discarded("draining and closing the listener leaves no connection for the next copy");
    }

    pub(super) async fn close(self) {
        self.end(ListenerEnd::Close)
            .await
            .discarded("closing the listener leaves no connection for the next copy");
    }
}

struct BrokerConnection<C> {
    connector: C,
    host: IngestorConnectorHost,
    ready: bool,
}

impl<C: BrokerIngestorConnector> BrokerConnection<C> {
    async fn close(&mut self) {
        if let Err(error) = self.connector.close().await {
            self.host.handle().report_error(format!("{error:#}"));
        }
    }
}

/// The host state that survives the end of a graph copy. The quiesce ends the reader if the
/// installed ingestor is dropped, stopped or relinquished.
struct PausedBrokerIntake {
    quiesce: Arc<IngestorQuiesceControl>,
    mode: IngestQuiesceMode,
    metrics: IngestorInteractionMetrics,
    held: nervix_execution::HeldLine,
    policy: BrokerIngestorPolicy,
    retry: IngestorRetryCadence,
}

enum PausedRead {
    Continue,
    Retry(Duration),
    Closed,
}

impl PausedBrokerIntake {
    async fn retain(&self, messages: Vec<IngestorIntakeMessage<'_>>, bytes: u64) {
        self.metrics.reads.payloads(messages.len(), bytes);
        let mut held = self.held.hold(bytes);
        let unacknowledged = matches!(self.policy.acknowledgement, IngestorAckPolicy::None);
        if !self.quiesce.buffers_during_replacement(&self.mode) {
            let dropped = if unacknowledged { 1 } else { messages.len() };
            self.quiesce.record_dropped(dropped.arch_into());
            return;
        }
        if unacknowledged {
            let payload = RuntimeIngestorHost::owned_batch(messages)
                .await
                .counted_by(held);
            self.quiesce.retain_during_replacement(&self.mode, payload);
            return;
        }
        // As in the running loop, each acknowledged message has its own place in the buffer.
        for message in messages {
            nervix_primitives::task::consume_budget().await;
            let count = held.split_off(message.payload.len().arch_into());
            let payload = RuntimeIngestorHost::owned_message(&message).counted_by(count);
            self.quiesce.retain_during_replacement(&self.mode, payload);
        }
    }

    /// The paused reader ends both for a requested transfer and for the terminal stops
    /// that also end the normal ingestor loop.
    async fn wait_for_end(
        &self,
        end: &mut oneshot::Receiver<ListenerEnd>,
        host: &IngestorHost,
    ) -> ListenerEnd {
        let client_stop = host.client_receive_stop();
        nervix_primitives::select! {
            biased;
            () = self.quiesce.wait_until_listener_stops() => ListenerEnd::Close,
            failure = client_stop.wait() => {
                host.report_error(failure.to_string());
                ListenerEnd::Close
            }
            end = end => end.unwrap_or(ListenerEnd::Close),
        }
    }

    fn retry_after(&mut self, host: &IngestorHost, error: &Report<IngestorError>) -> Duration {
        let delay = self.retry.take_wait().after(error);
        host.record_transient_error(ingestor_failure_reason(error), delay);
        host.report_error(format!("{error:#}"));
        delay
    }

    async fn wait_to_retry(
        &self,
        end: &mut oneshot::Receiver<ListenerEnd>,
        host: &IngestorHost,
        wait: Duration,
    ) -> Option<ListenerEnd> {
        nervix_primitives::select! {
            biased;
            disposition = self.wait_for_end(end, host) => Some(disposition),
            () = nervix_primitives::declare_timer!(
                retry,
                "Spaces retries after a held broker listener fails",
                setting = "RETRY POLICY BACKOFF, MAX or connector-reconnect-initial-delay, connector-reconnect-max-delay" => {
                    nervix_primitives::time::sleep(wait)
                }
            ) => None,
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the reader retains each position until the connector settles it"
        )
    )]
    async fn settle<C: BrokerIngestorConnector>(
        &mut self,
        connection: &mut BrokerConnection<C>,
        batch: IngestorResult<IngestorBatch<C::Message>>,
    ) -> PausedRead {
        let messages = match batch {
            Ok(IngestorBatch::Messages(messages)) => {
                self.metrics.reads.read(if messages.is_empty() {
                    IngestorReadOutcome::Empty
                } else {
                    IngestorReadOutcome::Delivered
                });
                messages
            }
            Ok(IngestorBatch::Interrupted { gathered }) => {
                self.metrics.reads.read(IngestorReadOutcome::Interrupted);
                gathered
            }
            Ok(IngestorBatch::Oversized { payloads }) => {
                self.metrics
                    .oversized_payloads
                    .inc_by(payloads.get().arch_into());
                return PausedRead::Continue;
            }
            Ok(IngestorBatch::OversizedRejection(error)) => {
                self.metrics.oversized_payloads.inc();
                connection.host.handle().report_error(format!("{error:#}"));
                return PausedRead::Continue;
            }
            Ok(IngestorBatch::Closed) => return PausedRead::Closed,
            Ok(IngestorBatch::ResumeRequired) => {
                connection.ready = false;
                let error = Report::new(IngestorError::ResumeRequired {
                    connector: C::KIND.connector().keyword(),
                });
                return PausedRead::Retry(self.retry_after(connection.host.handle(), &error));
            }
            Err(error) => {
                self.metrics.reads.read(IngestorReadOutcome::Failed);
                return PausedRead::Retry(self.retry_after(connection.host.handle(), &error));
            }
        };
        if messages.is_empty() {
            return PausedRead::Continue;
        }
        let bytes = raw_payload_bytes(messages.iter().map(|message| message.payload()));
        let intake = messages
            .iter()
            .map(|message| IngestorIntakeMessage {
                payload: message.payload(),
                metadata: message.metadata(),
            })
            .collect();
        self.retain(intake, bytes).await;
        let positions = messages
            .iter()
            .map(|message| message.position().clone())
            .collect::<Vec<_>>();
        let started_at = Instant::now();
        let result = connection.connector.acknowledge(&positions).await;
        self.metrics.acknowledgements.transport_settlement(
            IngestorSettlementOperation::Acknowledge,
            IngestorSettlementOutcome::from(&result),
            started_at.elapsed(),
        );
        match result {
            Ok(()) => {
                connection.host.handle().clear_transient_error();
                self.retry.reset();
                PausedRead::Continue
            }
            Err(error) => {
                connection.ready = false;
                PausedRead::Retry(self.retry_after(connection.host.handle(), &error))
            }
        }
    }
}

/// Reads through the pause under the old copy's policy. A handoff cancels the read and still
/// consumes what it gathered, before either passing the connection on or closing it.
async fn read_during_replacement<C: BrokerIngestorConnector>(
    connection: &mut BrokerConnection<C>,
    intake: &mut PausedBrokerIntake,
    end: &mut oneshot::Receiver<ListenerEnd>,
) -> Option<ListenerEnd> {
    let cancellation = IngestorReadCancellation::new();
    let request = batch_request(
        intake.policy.acknowledgement,
        intake.policy.unacknowledged_poll_batch,
    );
    let (batch, handoff) = {
        let mut read = pin!(connection.connector.next_batch(
            connection.host.handle(),
            request,
            &cancellation
        ));
        nervix_primitives::select! {
            biased;
            disposition = intake.wait_for_end(end, connection.host.handle()) => {
                cancellation.cancel();
                (read.await, Some(disposition))
            }
            batch = &mut read => (batch, None),
        }
    };
    match (intake.settle(connection, batch).await, handoff) {
        (PausedRead::Closed, _) => Some(ListenerEnd::Close),
        (_, Some(end)) => Some(end),
        (PausedRead::Retry(delay), None) => {
            intake
                .wait_to_retry(end, connection.host.handle(), delay)
                .await
        }
        (PausedRead::Continue, None) => None,
    }
}

async fn resume_paused_listener<C: BrokerIngestorConnector>(
    connection: &mut BrokerConnection<C>,
    intake: &mut PausedBrokerIntake,
    end: &mut oneshot::Receiver<ListenerEnd>,
) -> Option<ListenerEnd> {
    connection.ready = false;
    let host = connection.host.handle();
    let resumed = nervix_primitives::select! {
        biased;
        disposition = intake.wait_for_end(end, host) => return Some(disposition),
        resumed = resume_ingestor(&mut connection.connector, host) => resumed,
    };
    intake
        .metrics
        .acknowledgements
        .resume(IngestorResumeOutcome::from(&resumed));
    let wait = match resumed {
        Ok(IngestorResume::Ready) => {
            connection.ready = true;
            host.clear_transient_error();
            return None;
        }
        Ok(IngestorResume::Waiting { until }) => {
            return nervix_primitives::select! {
                biased;
                disposition = intake.wait_for_end(end, host) => Some(disposition),
                () = until.arrived() => None,
            };
        }
        Err(error) => intake.retry_after(host, &error),
    };
    intake.wait_to_retry(end, host, wait).await
}

async fn paused_broker<C: BrokerIngestorConnector>(
    mut connection: BrokerConnection<C>,
    mut intake: PausedBrokerIntake,
    mut end: oneshot::Receiver<ListenerEnd>,
) -> Option<Box<dyn Any + Send>> {
    let end = loop {
        nervix_primitives::task::consume_budget().await;
        let next = if connection.ready && !connection.connector.needs_resume() {
            read_during_replacement(&mut connection, &mut intake, &mut end).await
        } else {
            resume_paused_listener(&mut connection, &mut intake, &mut end).await
        };
        if let Some(end) = next {
            break end;
        }
    };
    if end == ListenerEnd::Reuse {
        return Some(Box::new(connection));
    }
    if end == ListenerEnd::DrainAndClose && connection.ready {
        match connection
            .connector
            .drain_before_suspend(nervix_connector::IngestorSuspendDrain::LeaveSubscription)
            .await
        {
            Ok(drained) if !drained.is_empty() => {
                let _ = intake
                    .settle(&mut connection, Ok(IngestorBatch::Messages(drained)))
                    .await;
            }
            Ok(_) => {}
            Err(error) => connection.host.handle().report_error(format!("{error:#}")),
        }
    }
    connection.close().await;
    None
}

/// Runs a graph copy on its single existing subscription, hands over an overlapping shared
/// subscription once the fresh copy subscribes, or opens a fresh subscription.
pub(super) async fn run_broker_with_replacement<C: BrokerIngestorConnector>(
    connector: C,
    mut host: RuntimeIngestorHost,
    source: IngestorConnectorPlan,
    policy: BrokerIngestorPolicy,
    mut shutdown: watch::Receiver<bool>,
    retry_settings: nervix_connector::RetryBackoffSettings,
) {
    let quiesce = host.quiesce.clone();
    let replacement = &quiesce.listener_replacement;
    let mut connection = BrokerConnection {
        connector,
        host: host.take_connector_owner(),
        ready: false,
    };
    let mut inherited = false;
    let mut overlap_listener = None;
    if let Some(listener) = replacement.take() {
        match listener.source.listener_replacement_compatibility(&source) {
            ListenerReplacementCompatibility::Reuse => {
                if let Some(transport) = listener.end(ListenerEnd::Reuse).await {
                    connection.close().await;
                    connection = *transport
                        .downcast::<BrokerConnection<C>>()
                        .ok()
                        .verified("compatible input plans compose the same connector type");
                    inherited = true;
                }
            }
            ListenerReplacementCompatibility::OverlapHandover => {
                // Keep the old client subscribed and buffering until the new client completes
                // SUBACK, then cleanly unsubscribe and drain it so no message sees zero
                // subscribers on the shared subscription.
                overlap_listener = Some(listener);
            }
            ListenerReplacementCompatibility::Incompatible => {
                // In particular, this waits for the previous connection to close before the new
                // connector resumes and subscribes.
                listener.close().await;
            }
        }
    }

    host.connector_handle = connection.host.handle().clone();
    let metrics = host.interactions.clone();
    let held = host.held_payloads.clone();
    let shutdown_sender = host.shutdown_sender.clone();
    let mut host = IngestorLoopHost::new(host);
    if connection.ready {
        host.mark_ready();
        host.mark_subscription_active();
    }
    let client_stop = connection.host.handle().client_receive_stop();
    connection.ready = {
        let mut run = pin!(run_broker_copy(
            &mut connection.connector,
            &mut host,
            policy,
            &mut shutdown,
            retry_settings,
            connection.ready,
            overlap_listener,
        ));
        nervix_primitives::select! {
            biased;
            failure = client_stop.wait(), if inherited => {
                connection.host.handle().report_error(failure.to_string());
                if let Some(shutdown) = shutdown_sender.upgrade() {
                    shutdown.send_replace(true);
                }
                run.await
            }
            ready = &mut run => ready,
        }
    };
    host.mark_unready();
    drop(host);

    let ending = if let Some(mode) = replacement.take_request()
        && client_stop.failure().is_none()
    {
        let intake = PausedBrokerIntake {
            quiesce: quiesce.clone(),
            mode,
            metrics,
            held,
            policy,
            retry: IngestorRetryCadence::new(policy.retry, retry_settings),
        };
        replacement.park(source, connection, intake)
    } else {
        Some(connection)
    };
    if let Some(mut connection) = ending {
        connection.close().await;
    }
}
