//! The runtime loop of a paced ingestor.
//!
//! Layer: data plane.
//! - **Owns.** Resume, paced polls, and their retry and quiesce handling.
//! - **Depends on.** The ingestor contract, the host intake and the bound cadence.
//! - **Must not know.** Transport drivers, configuration Models or placement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the paced ingestor loop")
)]

use super::{super::super::reconnect_backoff::connector_retry_delay, *};

#[async_trait]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained paced ingestor host handles every poll and acknowledgement"
    )
)]
pub(super) trait PacedIngestorLoopServices: IngestorLoopServices {
    fn record_poll(&self, outcome: IngestorReadOutcome, elapsed: Duration);
    /// Takes in the messages `poll` returned, in intake batches of at most `intake_batch`
    /// messages, each an ingest group of its own.
    async fn intake_poll(
        &mut self,
        poll: IngestorPoll,
        intake_batch: NonZeroUsize,
    ) -> IngestorIntakeResult<bool>;
    fn should_skip_poll(&self) -> bool;
    fn maximum_retry_delay(&self) -> Duration;
    #[cfg(feature = "testing")]
    fn refused_credentials(&self) -> bool {
        false
    }
    /// Publishes a failed poll's or resume's `reason`, with the back-off hint a poll's answer
    /// stated.
    fn record_poll_error(&self, reason: String, hint: Option<BackoffHint>);
}

#[async_trait]
impl PacedIngestorLoopServices for RuntimeIngestorHost {
    fn record_poll(&self, outcome: IngestorReadOutcome, elapsed: Duration) {
        self.interactions.reads.poll(outcome, elapsed);
    }

    async fn intake_poll(
        &mut self,
        poll: IngestorPoll,
        intake_batch: NonZeroUsize,
    ) -> IngestorIntakeResult<bool> {
        RuntimeIngestorHost::intake_poll(self, poll, intake_batch).await
    }

    fn should_skip_poll(&self) -> bool {
        self.quiesce.should_skip_poll()
    }

    fn maximum_retry_delay(&self) -> Duration {
        self.runtime.inner.data_plane.reconnect_max()
    }

    #[cfg(feature = "testing")]
    fn refused_credentials(&self) -> bool {
        self.runtime
            .inner
            .fault_injection
            .ingestor_credentials_refused(&self.ingestor)
    }

    fn record_poll_error(&self, reason: String, hint: Option<BackoffHint>) {
        RuntimeIngestorHost::record_poll_error(self, reason, hint);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PacedIngestorAction {
    Poll,
    Restart,
    Stop,
}

pub(super) async fn prepare_paced_ingestor<C, H>(
    connector: &mut C,
    host: &mut H,
    connector_host: &IngestorHost,
    ready: &mut bool,
    failed_poll: &mut bool,
    shutdown: &mut watch::Receiver<bool>,
    error_retry: Duration,
) -> PacedIngestorAction
where
    C: IngestorConnector,
    H: PacedIngestorLoopServices,
{
    if !host.wait_until_active().await {
        return PacedIngestorAction::Stop;
    }
    if host.should_suspend_intake() {
        flush_paced_ingestor(host).await;
        if *ready {
            host.record_suspend(IngestorSuspendCause::Quiesce);
            if let Err(error) = connector.suspend().await {
                host.report_error(format!("{error:#}"));
            }
            *ready = false;
            host.mark_unready();
        }
        let keep_running = nervix_primitives::select! {
            changed = shutdown.changed() => !(changed.is_err() || *shutdown.borrow()),
            _ = host.wait_until_not_suspended() => true,
        };
        return if keep_running {
            PacedIngestorAction::Restart
        } else {
            PacedIngestorAction::Stop
        };
    }

    if !*ready || connector.needs_resume() {
        if *ready && *failed_poll {
            // The failed poll left the ready connector needing a resume.
            host.record_suspend(IngestorSuspendCause::ReadFailure);
        }
        *failed_poll = false;
        flush_paced_ingestor(host).await;
        #[cfg(feature = "testing")]
        let resumed = if host.refused_credentials() {
            Err(crate::fault_injection::IngestorCredentialsRefused::report(
                C::KIND,
            ))
        } else {
            resume_ingestor(connector, connector_host).await
        };
        #[cfg(not(feature = "testing"))]
        let resumed = resume_ingestor(connector, connector_host).await;
        host.record_resume(IngestorResumeOutcome::from(&resumed));
        match resumed {
            Ok(IngestorResume::Ready) => {
                *ready = true;
                host.mark_ready();
                host.clear_transient_error();
            }
            Ok(IngestorResume::Waiting { retry_after }) => {
                *ready = false;
                host.mark_unready();
                return if wait_for_paced_retry(host, shutdown, retry_after).await {
                    PacedIngestorAction::Restart
                } else {
                    PacedIngestorAction::Stop
                };
            }
            Err(error) => {
                *ready = false;
                host.mark_unready();
                let misconfigured =
                    error.current_context().outcome() == ConnectorOutcome::Misconfiguration;
                let delay =
                    connector_retry_delay(misconfigured, error_retry, host.maximum_retry_delay());
                if misconfigured || error.contains::<EntityVerificationError>() {
                    host.record_transport_failure(&error, delay);
                    host.report_error(format!("{error:#}"));
                } else {
                    host.record_poll_error(format!("{error:#}"), None);
                }
                return if wait_for_paced_retry(host, shutdown, delay).await {
                    PacedIngestorAction::Restart
                } else {
                    PacedIngestorAction::Stop
                };
            }
        }
    }

    PacedIngestorAction::Poll
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained paced ingestor handles every poll, retry and acknowledgement"
    )
)]
pub(super) async fn run_paced_ingestor<C, H, D>(
    mut connector: C,
    mut host: H,
    mut cadence: D,
    intake_batch: NonZeroUsize,
    mut shutdown: watch::Receiver<bool>,
    error_retry: Duration,
) where
    C: PacedIngestorConnector,
    H: PacedIngestorLoopServices,
    D: PacedIngestorCadence,
{
    let cadence_cancellation = CancellationToken::new();
    let connector_host = nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "the paced loop takes its connector's handle once, before its first resume; every resume \
         and poll reuses it",
        host.connector_host()
    );
    let mut ready = false;
    let mut failed_poll = false;
    // The instant the last failed poll's answer asked the next poll to wait for, until that next
    // poll's beat takes it.
    let mut deferral: Option<Instant> = None;

    loop {
        nervix_primitives::task::consume_budget().await;
        let preparation = prepare_paced_ingestor(
            &mut connector,
            &mut host,
            &connector_host,
            &mut ready,
            &mut failed_poll,
            &mut shutdown,
            error_retry,
        )
        .await;
        match preparation {
            PacedIngestorAction::Poll => {}
            PacedIngestorAction::Restart => continue,
            PacedIngestorAction::Stop => break,
        }

        match host.replay_buffered().await {
            Ok(true) => {
                flush_paced_ingestor(&mut host).await;
                continue;
            }
            Ok(false) => {}
            Err(error) => host.report_error(format!("{error:#}")),
        }

        let due_at = nervix_primitives::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
                continue;
            }
            _ = host.wait_for_quiesce_change() => {
                continue;
            }
            due_at = cadence.next(&cadence_cancellation) => due_at,
        };
        let due_at = match due_at {
            Ok(due_at) => due_at,
            Err(error) => {
                host.report_error(format!("could not advance ingestor cadence: {error:#}"));
                break;
            }
        };
        let deferred = defer_paced_poll(
            &mut host,
            &mut cadence,
            &cadence_cancellation,
            &mut shutdown,
            deferral.take(),
            due_at,
        )
        .await;
        let due_at = match deferred {
            DeferredPoll::Poll(due_at) => due_at,
            DeferredPoll::Restart => continue,
            DeferredPoll::Stop => break,
        };
        if host.should_skip_poll() {
            continue;
        }

        let started_at = Instant::now();
        let poll = nervix_primitives::select! {
            changed = shutdown.changed() => {
                host.record_poll(IngestorReadOutcome::Interrupted, started_at.elapsed());
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
                continue;
            }
            _ = host.wait_for_quiesce_change() => {
                host.record_poll(IngestorReadOutcome::Interrupted, started_at.elapsed());
                continue;
            }
            poll = connector.poll(&connector_host, due_at) => poll,
        };
        let elapsed = started_at.elapsed();
        let poll = match poll {
            Ok(poll) => {
                let outcome = if poll.messages.is_empty() {
                    IngestorReadOutcome::Empty
                } else {
                    IngestorReadOutcome::Delivered
                };
                host.record_poll(outcome, elapsed);
                failed_poll = false;
                poll
            }
            Err(error) => {
                host.record_poll(IngestorReadOutcome::Failed, elapsed);
                failed_poll = true;
                if error.current_context().outcome() == ConnectorOutcome::Misconfiguration {
                    let delay = host.maximum_retry_delay();
                    host.record_transport_failure(&error, delay);
                    host.report_error(format!("{error:#}"));
                    if !wait_for_paced_retry(&mut host, &mut shutdown, delay).await {
                        break;
                    }
                    continue;
                }
                // An answer asking to slow down defers the next poll to the instant it named, and
                // inspection shows the wait and its source until a poll succeeds.
                let hint = error.downcast_ref::<BackoffHint>().copied();
                deferral = paced_poll_deferral(hint);
                host.record_poll_error(format!("{error:#}"), hint);
                continue;
            }
        };
        host.clear_transient_error();
        match host.intake_poll(poll, intake_batch).await {
            Ok(true) => flush_paced_ingestor(&mut host).await,
            Ok(false) => {}
            // The ingestor stopped while the poll waited, which is no failure; the loop sees the
            // stop at its next turn.
            Err(error) if error.current_context().stopped() => {}
            Err(error) => host.report_error(format!("{error:#}")),
        }
    }

    flush_paced_ingestor(&mut host).await;
    if let Err(error) = nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "terminal ingestor teardown closes its exact connector instance after the polling loop \
         ends",
        connector.close()
    )
    .await
    {
        host.report_error(format!("{error:#}"));
    }
    host.mark_unready();
}

async fn flush_paced_ingestor<H>(host: &mut H)
where
    H: IngestorLoopServices,
{
    if let Err(error) = host.flush().await {
        host.report_error(format!("{error:#}"));
    }
}
