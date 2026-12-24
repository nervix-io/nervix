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

use super::*;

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
    /// Takes in what `poll` answered: messages read whole in intake batches of at most
    /// `intake_batch` messages, each an ingest group of its own, or one answer as it arrives.
    async fn intake_poll(
        &mut self,
        poll: IngestorPoll,
        intake_batch: NonZeroUsize,
    ) -> IngestorIntakeResult<PollIntake>;
    /// Begins the loop's next poll, as [`begin_read`](IngestorLoopServices::begin_read) begins a
    /// broker's read, and answers whether the loop may send it. A pause can also skip the polls of
    /// an ingestor it does not suspend.
    fn begin_poll(&mut self) -> bool;
    /// What a scenario's test peer answers the next resume, absent while it refuses nothing.
    #[cfg(feature = "testing")]
    fn resume_fault(&self) -> Option<crate::fault_injection::IngestorResumeFault> {
        None
    }
    /// Engages or releases the entity hold a scenario armed for this ingestor, at this turn.
    #[cfg(feature = "testing")]
    fn apply_hold_turn(&self) {}
    /// Publishes a failed poll's `reason`, with the back-off hint its answer stated.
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
    ) -> IngestorIntakeResult<PollIntake> {
        let cut = self.cut.clone();
        let intake = RuntimeIngestorHost::intake_poll(self, poll, intake_batch);
        unless_cut(cut, std::pin::pin!(intake)).await
    }

    fn begin_poll(&mut self) -> bool {
        self.loop_read.begin_poll()
    }

    #[cfg(feature = "testing")]
    fn resume_fault(&self) -> Option<crate::fault_injection::IngestorResumeFault> {
        self.runtime
            .inner
            .fault_injection
            .ingestor_resume_fault(&self.ingestor)
    }

    #[cfg(feature = "testing")]
    fn apply_hold_turn(&self) {
        let ingestor = DomainNodeRef::node_in(
            self.domain.clone(),
            ModelKind::Ingestor,
            self.ingestor.clone(),
        );
        let turn = self
            .runtime
            .inner
            .fault_injection
            .ingestor_hold_turn(&ingestor);
        match turn {
            Some(crate::fault_injection::IngestorHoldTurn::Engage) => {
                self.quiesce.engage(IngestorQuiesceCause::EntityHold);
            }
            Some(crate::fault_injection::IngestorHoldTurn::Release) => {
                // The host engaged this hold at an earlier turn, so the release always finds it.
                self.quiesce.release(IngestorQuiesceCause::EntityHold);
            }
            None => {}
        }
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
    retry: &mut IngestorRetryCadence,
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
        let resumed = match host.resume_fault() {
            Some(fault) => Err(fault.report(C::KIND)),
            None => resume_ingestor(connector, connector_host).await,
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
            Ok(IngestorResume::Waiting { until }) => {
                *ready = false;
                host.mark_unready();
                return if wait_for_paced_announcement(host, shutdown, until).await {
                    PacedIngestorAction::Restart
                } else {
                    PacedIngestorAction::Stop
                };
            }
            Err(error) => {
                *ready = false;
                host.mark_unready();
                let delay = retry.take_wait().after(&error);
                host.record_transport_failure(&error, delay);
                host.report_error(format!("{error:#}"));
                return if nervix_primitives::declare_timer!(
                    retry,
                    "Spaces resume attempts after a paced ingestor failure",
                    setting = "RETRY POLICY BACKOFF, MAX or connector-reconnect-initial-delay, connector-reconnect-max-delay" => wait_for_paced_retry(host, shutdown, delay)
                )
                .await
                {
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
    mut retry: IngestorRetryCadence,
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
        #[cfg(feature = "testing")]
        host.apply_hold_turn();
        let preparation = prepare_paced_ingestor(
            &mut connector,
            &mut host,
            &connector_host,
            &mut ready,
            &mut failed_poll,
            &mut shutdown,
            &mut retry,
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
            // An enforced stop, or the end of the node's executor, cut the delivery, which is no
            // failure, and it ends the loop.
            Err(error) if error.current_context().stopped() => break,
            Err(error) => {
                host.report_error(format!("{error:#}"));
                flush_paced_ingestor(&mut host).await;
            }
        }

        // A beat is spent once the cadence hands it out, and any quiesce change the loop has yet to
        // look at ends the poll for it. So the loop looks at a change first, such as the end of a
        // pause the beat fell due in.
        let due_at = nervix_primitives::select! {
            biased;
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
        if !host.begin_poll() {
            continue;
        }

        let started_at = Instant::now();
        let poll = nervix_primitives::select! {
            changed = shutdown.changed() => {
                host.end_read();
                host.record_poll(IngestorReadOutcome::Interrupted, started_at.elapsed());
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
                continue;
            }
            _ = host.wait_for_quiesce_change() => {
                host.end_read();
                host.record_poll(IngestorReadOutcome::Interrupted, started_at.elapsed());
                continue;
            }
            poll = connector.poll(&connector_host, due_at) => poll,
        };
        let elapsed = started_at.elapsed();
        let poll = match poll {
            Ok(poll) => {
                // An answer still arriving has its outcome once the host read it.
                if !poll.answer.arrives() {
                    let outcome = if poll.answer.is_empty() {
                        IngestorReadOutcome::Empty
                    } else {
                        IngestorReadOutcome::Delivered
                    };
                    host.record_poll(outcome, elapsed);
                    failed_poll = false;
                    retry.reset();
                }
                poll
            }
            Err(error) => {
                host.end_read();
                host.record_poll(IngestorReadOutcome::Failed, elapsed);
                failed_poll = true;
                if error.current_context().outcome() == ConnectorOutcome::Misconfiguration {
                    let delay = retry.take_wait().after(&error);
                    host.record_transport_failure(&error, delay);
                    host.report_error(format!("{error:#}"));
                    if !nervix_primitives::declare_timer!(
                        retry,
                        "Spaces attempts after a paced ingestor reports a misconfiguration",
                        setting = "RETRY POLICY BACKOFF, MAX or connector-reconnect-initial-delay, connector-reconnect-max-delay" => wait_for_paced_retry(&mut host, &mut shutdown, delay)
                    )
                    .await
                    {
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
        if !poll.answer.arrives() {
            host.clear_transient_error();
        }
        let taken = host.intake_poll(poll, intake_batch).await;
        host.end_read();
        match taken {
            Ok(intake) => {
                if let Some(end) = intake.arriving {
                    failed_poll =
                        !record_arriving_poll(&mut host, end, started_at.elapsed(), &mut retry);
                }
                if intake.entered {
                    flush_paced_ingestor(&mut host).await;
                }
            }
            // The ingestor stopped while the poll waited, which is no failure; the loop sees the
            // stop at its next turn.
            Err(error) if error.current_context().stopped() => {}
            Err(error) => {
                host.report_error(format!("{error:#}"));
                // What the poll delivered before it failed does not wait for the next one.
                flush_paced_ingestor(&mut host).await;
            }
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

/// Records the outcome of a poll whose answer arrived as it was read, once `end` says how its
/// reading ended, `elapsed` after the poll started, and answers whether the poll succeeded. A
/// transport that failed before the answer ended fails the poll as a transient error, which the
/// next poll retries; the messages decoded before the failure were taken in.
fn record_arriving_poll<H>(
    host: &mut H,
    end: ArrivingAnswerEnd,
    elapsed: Duration,
    retry: &mut IngestorRetryCadence,
) -> bool
where
    H: PacedIngestorLoopServices,
{
    match end {
        ArrivingAnswerEnd::Failed { failure, .. } => {
            host.record_poll(IngestorReadOutcome::Failed, elapsed);
            host.record_poll_error(format!("{failure:#}"), None);
            false
        }
        ArrivingAnswerEnd::Read { bytes: 0 } => {
            host.record_poll(IngestorReadOutcome::Empty, elapsed);
            retry.reset();
            host.clear_transient_error();
            true
        }
        ArrivingAnswerEnd::Read { .. } | ArrivingAnswerEnd::NotTaken { .. } => {
            host.record_poll(IngestorReadOutcome::Delivered, elapsed);
            retry.reset();
            host.clear_transient_error();
            true
        }
    }
}

/// Hands the open group's rows on. A flush the stop ended is no failure to report.
async fn flush_paced_ingestor<H>(host: &mut H)
where
    H: IngestorLoopServices,
{
    if let Err(error) = host.flush().await
        && !error.current_context().stopped()
    {
        host.report_error(format!("{error:#}"));
    }
}
