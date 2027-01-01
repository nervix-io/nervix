//! Ingestor host loop engagement checks under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** Controlled ingestor dispatch and quiesce interleavings for the host loops, the
//!   interleavings of a stop or a suspension of intake with a broker read that gathers a batch,
//!   the interleavings of a flush that has to wait with the read it falls due in and a stop,
//!   the interleavings of a lost broker connection with the broker loop's acknowledgements and
//!   rejections, the interleavings of a drain's observation with a batch's confirmation, the
//!   interleavings of a quiesce change or a stop with the broker loop's hold while its `RATE LIMIT`
//!   allowance is spent, the interleavings of quiesce changes and a stop with the waits of the
//!   broker loop's retry cadence, and the interleavings of an announcement, a quiesce change or a
//!   stop with a broker resume that waits for what its host announces.
//! - **Depends on.** The production ingestor loops, ingestor contract, quiesce control, the runtime's
//!   batch acknowledgement and confirmed ACK roots, the gathering doubles of the read tests, the
//!   connection-bound doubles of the reconnect tests and Shuttle.
//! - **Must not know.** Broker drivers, model planning or external payload transports.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_connector::{HostAnnouncement, IngestMetadataRow, IngestorReadCancellation};
use nervix_connector_fake::{FakeIngestor as ChannelIngestor, FakeMessage as ChannelMessage};
use nervix_model_harness::shuttle::{check_pct, check_random};
// The dispatch count is a record: an unmodeled atomic is not a Shuttle scheduling point, so it
// changes in the same scheduling step as the dispatch it counts.
use nervix_primitives::unmodeled::sync::atomic::{AtomicUsize, Ordering};
use nervix_primitives::{
    sync::{Notify, StdArc, mpsc, oneshot, watch},
    time::{clear_triggers, trigger_timeouts},
};

use super::{
    read_tests::{
        GatheringIngestor, HostControl, IngestorSignals, ReadEvent, ReadLog, RecordingHost,
        ScriptedAllowance, assert_every_taken_position_taken_in_first, gathering_policy,
        unacknowledged_policy,
    },
    reconnect_tests::{
        RedeliveringBroker, RedeliveringIngestor, RedeliveryHost, sequential_policy,
    },
    transport_service::tests::NeverServiced,
    *,
};

const JOIN: &str = "the host loop runs until the check sends shutdown";

struct ChannelCadence {
    due: mpsc::Receiver<Timestamp>,
}

#[async_trait]
impl PacedIngestorCadence for ChannelCadence {
    async fn next(
        &mut self,
        _cancellation: &CancellationToken,
    ) -> DomainClockWaitResult<Timestamp> {
        Ok(self
            .due
            .recv()
            .await
            .assured("the check holds the cadence sender until it shuts the ingestor down"))
    }
}

struct ChannelHost {
    quiesce: Arc<IngestorQuiesceControl>,
    quiesce_observation: IngestorQuiesceObservation,
    replay_messages: Option<mpsc::Receiver<ChannelMessage>>,
    dispatch_started: Option<oneshot::Sender<()>>,
    finish_dispatch: Option<oneshot::Receiver<()>>,
    engagement_observed: Option<oneshot::Sender<()>>,
    dispatched: StdArc<AtomicUsize>,
    dispatch_completed: Option<mpsc::Sender<usize>>,
}

impl ChannelHost {
    fn mark_engagement_observed(&mut self) {
        if let Some(observed) = self.engagement_observed.take() {
            observed
                .send(())
                .assured("the check retains its engagement observer until the host reports it");
        }
    }
}

#[async_trait]
impl IngestorLoopServices for ChannelHost {
    fn connector_host(&self) -> nervix_connector::IngestorHost {
        nervix_connector_fake::FakeIngestorHost::default().host()
    }

    fn transport_reports(&self) -> Box<dyn IngestorTransportReports> {
        Box::new(NeverServiced)
    }

    fn record_read(&self, _outcome: nervix_connector::IngestorReadOutcome) {}
    fn record_read_payloads(&self, _payloads: usize, _bytes: u64) {}

    async fn intake_unacknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<()> {
        for message in messages {
            nervix_primitives::task::consume_budget().await;
            let payload = BufferedIngestPayload::new(
                message.payload,
                BufferedIngestMetadata::without_headers(),
                Timestamp::from_unix_nanos(1),
            );
            let decision = self.quiesce.intake(payload, false);
            if let Some(started) = self.dispatch_started.take() {
                started
                    .send(())
                    .assured("the check waits for the first dispatch to begin");
                self.finish_dispatch
                    .take()
                    .verified("the first dispatch owns its completion receiver")
                    .await
                    .assured("the check releases dispatch after engagement returns");
            }
            if let IngestorQuiesceIntake::Dispatch(_) = decision {
                let dispatched = self.dispatched.fetch_add(1, Ordering::SeqCst) + 1;
                if let Some(completed) = &self.dispatch_completed {
                    completed
                        .try_send(dispatched)
                        .assured("the check retains room for every scripted dispatch");
                }
            }
        }
        Ok(())
    }

    async fn intake_acknowledged(
        &mut self,
        _messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<IngestorBatchAcknowledgement> {
        panic!("a channel ingestor reads without acknowledgements");
    }

    async fn flush(&mut self) -> IngestorIntakeResult<()> {
        Ok(())
    }

    async fn replay_buffered(&mut self) -> IngestorIntakeResult<bool> {
        if self.quiesce.is_quiesced() {
            return Ok(false);
        }
        let Some(messages) = self.replay_messages.as_mut() else {
            return Ok(false);
        };
        let Ok(message) = messages.try_recv() else {
            return Ok(false);
        };
        self.intake_unacknowledged(vec![IngestorIntakeMessage {
            payload: &message.payload,
            metadata: message.metadata(),
        }])
        .await?;
        Ok(true)
    }

    fn next_flush(&self) -> Option<Instant> {
        None
    }

    fn should_suspend_intake(&self) -> bool {
        self.quiesce.should_suspend_intake()
    }

    async fn wait_for_quiesce_change(&mut self) {
        self.quiesce
            .wait_for_change_since(&mut self.quiesce_observation)
            .await;
        self.mark_engagement_observed();
    }

    async fn wait_until_not_suspended(&mut self) {
        self.mark_engagement_observed();
        self.quiesce.wait_until_not_suspended().await;
    }

    async fn wait_until_active(&mut self) -> bool {
        true
    }

    fn mark_ready(&self) {}
    fn mark_unready(&self) {}
    fn record_transport_failure(&self, error: &Report<IngestorError>, _retry_after: Duration) {
        let reason = ingestor_failure_reason(error);
        panic!("channel ingestor had an unexpected transient error: {reason}");
    }
    fn clear_transient_error(&self) {}
    fn report_error(&self, message: String) {
        panic!("channel ingestor reported an unexpected error: {message}");
    }
    fn record_acknowledgement(&self, outcome: &IngestorAcknowledgementOutcome) {
        panic!("an unacknowledged channel ingestor observed an acknowledgement wait: {outcome:?}");
    }
    fn record_transport_settlement(
        &self,
        _operation: IngestorSettlementOperation,
        _outcome: IngestorSettlementOutcome,
        _elapsed: Duration,
    ) {
    }
    fn record_resume(&self, _outcome: IngestorResumeOutcome) {}
    fn record_suspend(&self, _cause: IngestorSuspendCause) {}
    fn record_transport_redeliveries(&self, positions: usize) {
        panic!("a channel ingestor without positions discarded {positions} after a reconnect");
    }
    fn record_oversized_payloads(&self, payloads: NonZeroUsize) {
        panic!("a channel ingestor whose payloads all fit dropped {payloads} for their size");
    }
    fn record_unconfirmed_stop(&self, positions: usize) {
        panic!("a channel ingestor without positions left {positions} unconfirmed");
    }
}

#[async_trait]
impl PacedIngestorLoopServices for ChannelHost {
    fn record_poll(&self, _outcome: nervix_connector::IngestorReadOutcome, _elapsed: Duration) {}

    /// The channel double takes in a whole poll at once: the checks drive polls of one message.
    async fn intake_poll(
        &mut self,
        poll: IngestorPoll,
        _intake_batch: NonZeroUsize,
    ) -> IngestorIntakeResult<PollIntake> {
        let nervix_connector::IngestorPollAnswer::Messages(polled) = &poll.answer else {
            panic!("the checks drive polls of messages read whole");
        };
        let mut messages = Vec::with_capacity(polled.len());
        for message in polled {
            nervix_primitives::task::consume_budget().await;
            messages.push(IngestorIntakeMessage {
                payload: &message.payload,
                metadata: IngestMetadataRow::headers(
                    &message.headers,
                    &nervix_connector::NoIngestMetadata(0),
                ),
            });
        }
        if messages.is_empty() {
            return Ok(PollIntake {
                entered: false,
                arriving: None,
            });
        }
        self.intake_unacknowledged(messages).await?;
        Ok(PollIntake {
            entered: true,
            arriving: None,
        })
    }

    fn begin_poll(&mut self) -> bool {
        !self.quiesce.should_skip_poll()
    }

    fn record_poll_error(&self, reason: String, _hint: Option<nervix_connector::BackoffHint>) {
        panic!("channel ingestor had an unexpected poll error: {reason}");
    }
}

#[derive(Clone, Copy)]
enum IngestorFamily {
    Broker,
    Paced,
    Request,
}

const CAUSES: [IngestorQuiesceCause; 4] = [
    IngestorQuiesceCause::MemoryPressure,
    IngestorQuiesceCause::EntityHold,
    IngestorQuiesceCause::OwnershipHandoff,
    IngestorQuiesceCause::Shutdown,
];
const OBSERVATION_STEPS: usize = 64;

async fn observe_within_steps(mut observed: oneshot::Receiver<()>) {
    for _ in 0..OBSERVATION_STEPS {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::select! {
            biased;
            result = &mut observed => {
                result.assured("the host reports observation while its check is alive");
                return;
            }
            _ = nervix_primitives::task::yield_now() => {}
        }
    }
    panic!("the host did not observe quiesce engagement within {OBSERVATION_STEPS} steps");
}

async fn send_message(messages: &mpsc::Sender<ChannelMessage>, position: u64) {
    messages
        .send(ChannelMessage::new(
            position,
            vec![u8::try_from(position).assured("the check uses positions one and two")],
        ))
        .await
        .assured("the ingestor loop keeps its payload channel open until shutdown");
}

fn engagement_during_dispatch(family: IngestorFamily, cause: IngestorQuiesceCause) {
    shuttle::future::block_on(async move {
        let metrics = RuntimeMetrics::default();
        let domain = DomainName::try_from("shuttle")
            .assured("the check's domain is an identifier-shaped name");
        let ingestor = IngestorName::try_from("ingestor")
            .assured("the check's ingestor is an identifier-shaped name");
        let labels = metrics.register_ingestor_quiesce(
            &domain,
            &ingestor,
            Unit::SINGLE,
            None,
            nervix_models::IngestorEntityKind::Http(nervix_models::HttpIngestorEntity::Endpoint),
        );
        let quiesce = Arc::new(IngestorQuiesceControl::new(
            IngestQuiesceMode::Drop,
            metrics,
            labels,
        ));
        let dispatched = StdArc::new(AtomicUsize::new(0));
        let (messages, receiver) = mpsc::channel(2);
        let (replays, replay_receiver) = mpsc::channel(2);
        let (cadence, cadence_receiver) = mpsc::channel(2);
        let (dispatch_started, first_dispatch) = oneshot::channel();
        let (finish_dispatch, dispatch_release) = oneshot::channel();
        let (engagement_observed, observed) = oneshot::channel();
        let host = ChannelHost {
            quiesce: quiesce.clone(),
            quiesce_observation: quiesce.observation(),
            replay_messages: match family {
                IngestorFamily::Request => Some(replay_receiver),
                IngestorFamily::Broker | IngestorFamily::Paced => None,
            },
            dispatch_started: Some(dispatch_started),
            finish_dispatch: Some(dispatch_release),
            engagement_observed: Some(engagement_observed),
            dispatched: dispatched.clone(),
            dispatch_completed: None,
        };
        let (shutdown, shutdown_rx) = watch::channel(false);
        let connector = ChannelIngestor::new(receiver);
        if matches!(family, IngestorFamily::Request) {
            // Request ingestors only replay work already buffered when their loop starts.
            send_message(&replays, 1).await;
        }
        let loop_task = match family {
            IngestorFamily::Broker => {
                nervix_primitives::task::spawn(run_ingestor_instance_with_retry(
                    connector,
                    IngestorLoopHost::new(host),
                    BrokerIngestorPolicy {
                        unacknowledged_poll_batch: NonZeroUsize::MIN,
                        acknowledgement: IngestorAckPolicy::None,
                        retry: crate::runtime::reconnect_backoff::reconnect_policy(
                            nervix_models::DataPlaneSettings::default(),
                        ),
                        position_class: PositionClass::None,
                        supports_rate_limit_return: false,
                    },
                    shutdown_rx,
                    nervix_connector::RetryBackoffSettings::default(),
                ))
            }
            IngestorFamily::Paced => nervix_primitives::task::spawn(run_paced_ingestor(
                connector,
                host,
                ChannelCadence {
                    due: cadence_receiver,
                },
                NonZeroUsize::MIN,
                shutdown_rx,
                super::tests::cadence_of(crate::runtime::reconnect_backoff::reconnect_policy(
                    nervix_models::DataPlaneSettings::default(),
                )),
            )),
            IngestorFamily::Request => nervix_primitives::task::spawn(run_request_ingestor(
                connector,
                IngestorLoopHost::new(host),
                shutdown_rx,
            )),
        };

        match family {
            IngestorFamily::Broker => send_message(&messages, 1).await,
            IngestorFamily::Paced => {
                send_message(&messages, 1).await;
                cadence
                    .send(Timestamp::from_unix_nanos(1))
                    .await
                    .assured("the paced host awaits its first occurrence");
            }
            IngestorFamily::Request => {}
        }
        first_dispatch
            .await
            .assured("the ingestor begins its first dispatch");
        let (engaged, engagement_returned) = oneshot::channel();
        let engager = nervix_primitives::task::spawn({
            let quiesce = quiesce.clone();
            async move {
                quiesce.engage(cause);
                engaged
                    .send(())
                    .assured("the check waits for engagement to return");
            }
        });
        engagement_returned
            .await
            .assured("the engagement task returns");
        match family {
            IngestorFamily::Broker => send_message(&messages, 2).await,
            IngestorFamily::Paced => {
                send_message(&messages, 2).await;
                cadence
                    .send(Timestamp::from_unix_nanos(2))
                    .await
                    .assured("the paced host keeps its cadence channel open");
            }
            IngestorFamily::Request => send_message(&replays, 2).await,
        }
        finish_dispatch
            .send(())
            .assured("the first dispatch waits for release");

        observe_within_steps(observed).await;
        assert_eq!(
            dispatched.load(Ordering::SeqCst),
            1,
            "only the pre-engagement payload may have reached dispatch"
        );
        let releaser = nervix_primitives::task::spawn(async move {
            quiesce.release(cause);
        });
        releaser.await.assured(JOIN);
        shutdown.send_replace(true);
        loop_task.await.assured(JOIN);
        engager.await.assured(JOIN);
        drop(messages);
        drop(replays);
        drop(cadence);
    });
}

fn explore_family(family: IngestorFamily) {
    for cause in CAUSES {
        check_random(move || engagement_during_dispatch(family, cause), 250);
        check_pct(move || engagement_during_dispatch(family, cause), 250, 3);
    }
}

#[test]
fn shuttle_broker_ingestor_observes_engagement_during_dispatch() {
    explore_family(IngestorFamily::Broker);
}

#[test]
fn shuttle_paced_ingestor_observes_engagement_during_dispatch() {
    explore_family(IngestorFamily::Paced);
}

#[test]
fn shuttle_request_ingestor_observes_engagement_during_dispatch() {
    explore_family(IngestorFamily::Request);
}

/// What interrupts a broker read in the gathering check.
#[derive(Clone, Copy)]
enum ReadInterruptionCause {
    /// The ingestor stops.
    Stop,
    /// Intake is suspended, as a quiesce engagement that stops reading suspends it.
    Suspension,
}

/// A broker ingestor gathering a batch of up to three messages while its transport delivers two, and
/// a stop or a suspension of intake meets the read at any point of its gathering.
fn interrupted_gathering(cause: ReadInterruptionCause) {
    shuttle::future::block_on(async move {
        let (transport, receiver) = mpsc::channel(2);
        let events = ReadLog::new();
        let signals = Arc::new(IngestorSignals::new());
        let control = Arc::new(HostControl::new());
        let (shutdown, shutdown_rx) = watch::channel(false);
        let loop_task = nervix_primitives::task::spawn(run_ingestor_instance_with_retry(
            GatheringIngestor::new(receiver, events.clone(), signals.clone()),
            IngestorLoopHost::new(RecordingHost::new(events.clone(), control.clone())),
            gathering_policy(3),
            shutdown_rx,
            nervix_connector::RetryBackoffSettings::default(),
        ));
        let deliverer = nervix_primitives::task::spawn(async move {
            for position in [1, 2] {
                // The ingestor drops its transport once the loop has stopped, which may come first.
                if transport.send(position).await.is_err() {
                    break;
                }
            }
            // The transport stays open, so only the stop or the suspension ends the read.
            transport
        });

        match cause {
            ReadInterruptionCause::Stop => {}
            ReadInterruptionCause::Suspension => {
                // Only an ingestor the loop has resumed is suspended, so intake is suspended once the
                // loop reads. The batch can never fill, so the loop always reaches the suspension.
                signals.reading.notified().await;
                control.suspend_intake();
                signals.suspended.notified().await;
            }
        }
        shutdown.send_replace(true);
        loop_task.await.assured(JOIN);
        let _transport = deliverer
            .await
            .assured("the deliverer ends once it sent both messages or the ingestor stopped");

        let events = events.events();
        assert_every_taken_position_taken_in_first(&events);
        if let ReadInterruptionCause::Suspension = cause {
            assert!(
                events.contains(&ReadEvent::Suspended),
                "the suspension reached the ingestor"
            );
        }
    });
}

#[test]
fn shuttle_an_interrupted_broker_read_hands_the_host_every_message_it_took() {
    for cause in [
        ReadInterruptionCause::Stop,
        ReadInterruptionCause::Suspension,
    ] {
        check_random(move || interrupted_gathering(cause), 500);
        check_pct(move || interrupted_gathering(cause), 500, 3);
    }
}

/// A broker loop over a transport whose session goes on only while the loop drives it. The relays
/// behind its host fill at any point after the first message, so its next flush or its next batch
/// has to wait, and whichever waits, the loop services the session meanwhile. Then the relays drain
/// while the ingestor stops.
///
/// A flush falls due at any point after the batch that opened its group, and mostly inside the read
/// that follows. The read then gives way to it, with whatever it had gathered.
fn read_beside_a_waiting_flush() {
    shuttle::future::block_on(async move {
        let (transport, receiver) = mpsc::channel(4);
        for position in [1, 2] {
            transport
                .send(position)
                .await
                .assured("the check holds the receiver until the loop takes it");
        }
        let events = ReadLog::new();
        let signals = Arc::new(IngestorSignals::new());
        let control = Arc::new(HostControl::new());
        let service_began = Arc::new(Notify::new());
        let (shutdown, shutdown_rx) = watch::channel(false);
        let loop_task = nervix_primitives::task::spawn(run_ingestor_instance_with_retry(
            GatheringIngestor::new(receiver, events.clone(), signals.clone())
                .with_hold_maintenance(service_began.clone()),
            IngestorLoopHost::new(
                RecordingHost::new(events.clone(), control.clone())
                    .flushing_every(Duration::from_millis(250)),
            ),
            unacknowledged_policy(2),
            shutdown_rx,
            nervix_connector::RetryBackoffSettings::default(),
        ));

        signals.took.notified().await;
        control.fill_relays();
        // The first batch, its flush or the second batch meets the full relays, and the transport
        // stays open, so nothing but the stop ends the loop.
        for position in [3, 4] {
            transport
                .send(position)
                .await
                .assured("the loop reads until the check stops it");
        }
        service_began.notified().await;
        let stop = nervix_primitives::task::spawn(async move {
            shutdown.send_replace(true);
        });
        control.empty_relays();
        stop.await.assured("the stop only signals the loop");
        loop_task.await.assured(JOIN);

        let events = events.events();
        assert_every_taken_position_taken_in_first(&events);
        let last = |is_it: fn(&ReadEvent) -> bool| events.iter().rposition(is_it);
        let taken_in = last(|event| matches!(event, ReadEvent::TookIn(_)));
        let flushed = last(|event| matches!(event, ReadEvent::Flushed));
        let closed = last(|event| matches!(event, ReadEvent::Closed));
        assert!(
            taken_in < flushed && flushed < closed,
            "the loop handed on every row it took in before it closed the transport: {events:?}"
        );
    });
}

#[test]
fn shuttle_a_broker_read_that_gives_way_to_a_waiting_flush_loses_no_message_and_no_flushed_row() {
    check_random(read_beside_a_waiting_flush, 1_000);
    check_pct(read_beside_a_waiting_flush, 1_000, 3);
}

/// What meets the broker loop's hold while its `RATE LIMIT` allowance is spent.
#[derive(Clone, Copy, Debug)]
enum HoldMeets {
    /// A quiesce change that leaves the loop reading, after which the allowance returns.
    QuiesceChange,
    /// The ingestor's stop.
    Stop,
}

/// The label of the task whose hold the check's clock ends at its deadline.
#[derive(Clone, Debug)]
struct AllowanceDeadline;

/// A broker ingestor whose transport holds a message from the start, read for a host whose
/// allowance is spent, and a quiesce change or a stop that meets the loop's post-return hold at
/// any point.
///
/// The loop reads the message, returns it unconsumed, and services its transport while holding. A
/// quiesce change cancels the service and brings the loop back for a new turn. Once the allowance
/// returns, the service ends before the loop reads the returned message again and takes it in. A
/// stop ends the service and closes the transport without waiting for the allowance's deadline.
fn spent_allowance_hold(meets: HoldMeets) {
    // Timeout triggers are thread-local rather than per execution, so every execution starts
    // without the trigger an earlier one registered.
    clear_triggers();
    shuttle::future::block_on(async move {
        shuttle::current::set_label_for_task(shuttle::current::me(), AllowanceDeadline);
        let (transport, receiver) = mpsc::channel(2);
        transport
            .send(1)
            .await
            .assured("the check holds the receiver until the loop takes it");
        let events = ReadLog::new();
        let signals = Arc::new(IngestorSignals::new());
        let control = Arc::new(HostControl::new());
        let maintenance_started = Arc::new(Notify::new());
        // Far beyond any check: only the check's clock ends a hold at its deadline.
        let allowance = Arc::new(ScriptedAllowance::spent(Duration::from_secs(3600)));
        let (shutdown, shutdown_rx) = watch::channel(false);
        let check = nervix_primitives::task::spawn({
            let control = control.clone();
            let allowance = allowance.clone();
            let maintenance_started = maintenance_started.clone();
            async move {
                allowance.held_back.notified().await;
                maintenance_started.notified().await;
                if let HoldMeets::QuiesceChange = meets {
                    control.change_quiesce();
                    // The new turn reads the returned message, returns it again, and holds again.
                    allowance.held_back.notified().await;
                    maintenance_started.notified().await;
                    allowance.return_room();
                    trigger_timeouts(|labels| labels.get::<AllowanceDeadline>().is_some());
                    control.took_in.notified().await;
                }
                shutdown.send_replace(true);
                // The transport stays open until the loop stops, so only the stop ends a read.
                transport
            }
        });
        run_ingestor_instance_with_retry(
            GatheringIngestor::new(receiver, events.clone(), signals.clone())
                .with_hold_maintenance(maintenance_started),
            IngestorLoopHost::new(
                RecordingHost::new(events.clone(), control.clone()).with_allowance(allowance),
            ),
            gathering_policy(1).with_rate_limit_return(true),
            shutdown_rx,
            nervix_connector::RetryBackoffSettings::default(),
        )
        .await;
        let _transport = check
            .await
            .assured("the check task ends once it stopped the ingestor");

        let events = events.events();
        let holds = events
            .iter()
            .filter(|event| matches!(event, ReadEvent::HoldEnded))
            .count();
        let transport_activity: Vec<_> = events
            .iter()
            .filter(|event| {
                matches!(
                    event,
                    ReadEvent::MaintenanceStarted
                        | ReadEvent::MaintenanceEnded
                        | ReadEvent::Took(_)
                        | ReadEvent::Returned(_)
                        | ReadEvent::Closed
                )
            })
            .collect();
        match meets {
            HoldMeets::QuiesceChange => {
                let took_in = events
                    .iter()
                    .position(|event| *event == ReadEvent::TookIn(vec![1]))
                    .assured("the loop takes the returned message in once the allowance returns");
                let held_back = events[..took_in]
                    .iter()
                    .filter(|event| matches!(event, ReadEvent::HeldBack))
                    .count();
                assert_eq!(
                    held_back, 2,
                    "the loop held back before the quiesce change and again after it: {events:?}"
                );
                assert!(
                    events[took_in..]
                        .iter()
                        .all(|event| !matches!(event, ReadEvent::HeldBack)),
                    "the returned allowance holds nothing back: {events:?}"
                );
                assert_eq!(holds, 2, "each hold ended once: {events:?}");
                assert_eq!(
                    transport_activity,
                    [
                        &ReadEvent::Took(1),
                        &ReadEvent::Returned(vec![1]),
                        &ReadEvent::MaintenanceStarted,
                        &ReadEvent::MaintenanceEnded,
                        &ReadEvent::Took(1),
                        &ReadEvent::Returned(vec![1]),
                        &ReadEvent::MaintenanceStarted,
                        &ReadEvent::MaintenanceEnded,
                        &ReadEvent::Took(1),
                        &ReadEvent::Closed,
                    ]
                );
                assert_every_taken_position_taken_in_first(&events);
            }
            HoldMeets::Stop => {
                assert!(
                    events
                        .iter()
                        .all(|event| !matches!(event, ReadEvent::TookIn(_))),
                    "a stopped loop took nothing in while held: {events:?}"
                );
                assert_eq!(holds, 1, "the stop ended the one hold: {events:?}");
                assert_eq!(
                    transport_activity,
                    [
                        &ReadEvent::Took(1),
                        &ReadEvent::Returned(vec![1]),
                        &ReadEvent::MaintenanceStarted,
                        &ReadEvent::MaintenanceEnded,
                        &ReadEvent::Closed,
                    ]
                );
                assert_every_taken_position_taken_in_first(&events);
            }
        }
    });
}

#[test]
fn shuttle_a_spent_allowance_holds_the_broker_loop_back_through_a_quiesce_until_it_returns_or_the_ingestor_stops()
 {
    for meets in [HoldMeets::QuiesceChange, HoldMeets::Stop] {
        check_random(move || spent_allowance_hold(meets), 500);
        check_pct(move || spent_allowance_hold(meets), 500, 3);
    }
}

/// A broker connection lost at any point of the loop, possibly twice, while the host acknowledges
/// two messages one at a time.
fn lost_connection_during_settlement(losses: usize) {
    shuttle::future::block_on(async move {
        let broker = RedeliveringBroker::shared([1, 2]);
        let (shutdown, shutdown_rx) = watch::channel(false);
        let loop_task = nervix_primitives::task::spawn(run_ingestor_instance_with_retry(
            RedeliveringIngestor::new(broker.clone()),
            IngestorLoopHost::new(RedeliveryHost::new(broker.clone(), false)),
            sequential_policy(PositionClass::BrokerRedelivered),
            shutdown_rx,
            nervix_connector::RetryBackoffSettings::default(),
        ));
        let loser = nervix_primitives::task::spawn({
            let broker = broker.clone();
            async move {
                for _ in 0..losses {
                    nervix_primitives::task::yield_now().await;
                    broker.lock().lose_connection();
                }
            }
        });

        // The ingestor closes once both messages are acknowledged and nothing is left to redeliver,
        // which ends the loop without a shutdown.
        loop_task
            .await
            .assured("the host loop ends when its ingestor closes");
        loser
            .await
            .assured("the loss task ends after its last loss");
        drop(shutdown);

        let broker = broker.lock();
        let mut acknowledged = broker.acknowledged.clone();
        acknowledged.sort_unstable();
        assert_eq!(
            acknowledged,
            vec![1, 2],
            "every message is acknowledged exactly once, on the connection that delivered it"
        );
        assert_eq!(
            broker.counted_redeliveries, broker.failed_rejections,
            "each rejection a lost connection failed is discarded and counted exactly once"
        );
    });
}

#[test]
fn shuttle_a_reconnect_discards_rejections_the_broker_redelivers() {
    for losses in [1, 2] {
        check_random(move || lost_connection_during_settlement(losses), 500);
        check_pct(move || lost_connection_during_settlement(losses), 500, 3);
    }
}

/// What one confirmation check observed of its batch, recorded without adding a scheduling point.
#[derive(Default)]
struct ConfirmationProgress {
    /// Batches whose last acknowledgement root the graph has begun to resolve.
    resolved_batches: AtomicUsize,
    /// Batches whose positions the ingestor's transport confirmed.
    confirmed_batches: AtomicUsize,
}

/// An ingestor that hands the loop its two messages as one batch, and whose transport takes a round
/// trip to confirm them.
struct ConfirmingChannelIngestor {
    queue: Vec<u64>,
    progress: StdArc<ConfirmationProgress>,
}

impl nervix_connector::ConnectorDeclarations for ConfirmingChannelIngestor {
    const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames =
        nervix_models::defined_names(Self::KIND.connector());
}

impl IngestorConnector for ConfirmingChannelIngestor {
    const KIND: nervix_models::IngestorEntityKind =
        nervix_models::IngestorEntityKind::Kafka(nervix_models::KafkaIngestorEntity::Topic);

    type Plan = ();

    async fn open(
        _plan: Self::Plan,
        _host: &nervix_connector::IngestorHost,
        _instance_index: u64,
    ) -> nervix_connector::IngestorResult<Self> {
        Err(Report::new(IngestorError::Open {
            connector: "confirming",
        }))
    }
}

#[async_trait]
impl BrokerIngestorConnector for ConfirmingChannelIngestor {
    type Message = ChannelMessage;
    type Position = u64;

    async fn next_batch(
        &mut self,
        _host: &nervix_connector::IngestorHost,
        _request: IngestorBatchRequest,
        _cancellation: &IngestorReadCancellation,
    ) -> nervix_connector::IngestorResult<IngestorBatch<Self::Message>> {
        if self.queue.is_empty() {
            return Ok(IngestorBatch::Closed);
        }
        let mut messages = Vec::with_capacity(self.queue.len());
        for position in self.queue.drain(..) {
            messages.push(ChannelMessage::new(
                position,
                vec![u8::try_from(position).assured("the check uses positions one and two")],
            ));
        }
        Ok(IngestorBatch::Messages(messages))
    }

    async fn acknowledge(
        &mut self,
        _positions: &[Self::Position],
    ) -> nervix_connector::IngestorResult<()> {
        // The request to the broker and its answer: a production ingestor awaits both before it
        // returns, while drains observe the node.
        nervix_primitives::task::yield_now().await;
        nervix_primitives::task::yield_now().await;
        self.progress
            .confirmed_batches
            .fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn reject(
        &mut self,
        positions: &[Self::Position],
    ) -> nervix_connector::IngestorResult<()> {
        panic!("every acknowledgement tree of the check succeeds, but {positions:?} were rejected");
    }
}

/// A host that dispatches each acknowledged batch on the runtime's confirmed roots and hands the
/// roots to the check's graph, which resolves them.
struct GraphHost {
    trackers: IngestorAckRootTrackers,
    roots: mpsc::Sender<Vec<AckSet>>,
    shutdown: watch::Receiver<bool>,
}

#[async_trait]
impl IngestorLoopServices for GraphHost {
    fn connector_host(&self) -> nervix_connector::IngestorHost {
        nervix_connector_fake::FakeIngestorHost::default().host()
    }

    fn transport_reports(&self) -> Box<dyn IngestorTransportReports> {
        Box::new(NeverServiced)
    }

    fn record_read(&self, _outcome: nervix_connector::IngestorReadOutcome) {}
    fn record_read_payloads(&self, _payloads: usize, _bytes: u64) {}

    async fn intake_unacknowledged(
        &mut self,
        _messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<()> {
        panic!("the check's ingestor reads in an acknowledged mode");
    }

    async fn intake_acknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<IngestorBatchAcknowledgement> {
        let mut roots = Vec::with_capacity(messages.len());
        let mut completions = Vec::with_capacity(messages.len());
        for _ in &messages {
            let (root, completion) = self.trackers.confirmed_root();
            roots.push(root);
            completions.push(completion);
        }
        self.roots
            .send(roots)
            .await
            .assured("the graph receives the one batch the check reads");
        Ok(IngestorBatchAcknowledgement::new(
            RuntimeBatchAcknowledgement::new(completions, self.shutdown.clone(), None),
        ))
    }

    async fn flush(&mut self) -> IngestorIntakeResult<()> {
        Ok(())
    }

    async fn replay_buffered(&mut self) -> IngestorIntakeResult<bool> {
        Ok(false)
    }

    fn next_flush(&self) -> Option<Instant> {
        None
    }

    fn should_suspend_intake(&self) -> bool {
        false
    }

    async fn wait_for_quiesce_change(&mut self) {
        std::future::pending::<()>().await;
    }

    async fn wait_until_not_suspended(&mut self) {
        std::future::pending::<()>().await;
    }

    async fn wait_until_active(&mut self) -> bool {
        true
    }

    fn mark_ready(&self) {}
    fn mark_unready(&self) {}
    fn record_transport_failure(&self, error: &Report<IngestorError>, _retry_after: Duration) {
        let reason = ingestor_failure_reason(error);
        panic!("the check's transport confirms every acknowledgement, but it failed: {reason}");
    }
    fn clear_transient_error(&self) {}
    fn report_error(&self, message: String) {
        panic!("the check's ingestor reported an unexpected error: {message}");
    }
    fn record_acknowledgement(&self, outcome: &IngestorAcknowledgementOutcome) {
        if let IngestorAcknowledgementOutcome::Failed { .. }
        | IngestorAcknowledgementOutcome::TimedOut { .. } = outcome
        {
            panic!("every acknowledgement tree of the check succeeds, but one failed: {outcome:?}");
        }
    }
    fn record_transport_settlement(
        &self,
        _operation: IngestorSettlementOperation,
        _outcome: IngestorSettlementOutcome,
        _elapsed: Duration,
    ) {
    }
    fn record_resume(&self, _outcome: IngestorResumeOutcome) {}
    fn record_suspend(&self, _cause: IngestorSuspendCause) {}
    fn record_transport_redeliveries(&self, positions: usize) {
        panic!("a replayable check ingestor discarded {positions} positions after a reconnect");
    }
    fn record_oversized_payloads(&self, payloads: NonZeroUsize) {
        panic!("a check ingestor whose payloads all fit dropped {payloads} for their size");
    }
    fn record_unconfirmed_stop(&self, positions: usize) {
        panic!("the check's ingestor closes on its own, but {positions} positions were left");
    }
}

/// The ownership-handoff drain reads of one check, each a read-modify-write as a drain makes it.
const DRAIN_OBSERVATIONS: usize = 12;

/// A drain observes the domain at any point while the graph resolves a two-message batch in either
/// order and the ingestor's transport takes a round trip to confirm it.
fn drain_observing_a_confirmation() {
    shuttle::future::block_on(async move {
        let trackers = IngestorAckRootTrackers::detached();
        let progress = StdArc::new(ConfirmationProgress::default());
        let (roots, mut batch_roots) = mpsc::channel(1);
        let (shutdown, shutdown_rx) = watch::channel(false);
        let retry = ParsedRetryPolicy {
            backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(1),
        };
        let policy = BrokerIngestorPolicy {
            unacknowledged_poll_batch: NonZeroUsize::MIN,
            acknowledgement: IngestorAckPolicy::Parallel {
                max_in_flight: NonZeroUsize::new(2).assured("two is a nonzero batch bound"),
                batch_timeout: Duration::from_millis(1),
                timeout: Duration::from_secs(1),
                retry,
            },
            retry,
            position_class: PositionClass::Replayable,
            supports_rate_limit_return: false,
        };
        let loop_task = nervix_primitives::task::spawn(run_ingestor_instance_with_retry(
            ConfirmingChannelIngestor {
                queue: vec![1, 2],
                progress: progress.clone(),
            },
            IngestorLoopHost::new(GraphHost {
                trackers: trackers.clone(),
                roots,
                shutdown: shutdown_rx.clone(),
            }),
            policy,
            shutdown_rx,
            nervix_connector::RetryBackoffSettings::default(),
        ));
        let graph = nervix_primitives::task::spawn({
            let progress = progress.clone();
            async move {
                let roots = batch_roots
                    .recv()
                    .await
                    .assured("the host hands the graph the roots of the batch the ingestor read");
                let unresolved = StdArc::new(AtomicUsize::new(roots.len()));
                let mut resolutions = Vec::with_capacity(roots.len());
                for root in roots {
                    let unresolved = unresolved.clone();
                    let progress = progress.clone();
                    resolutions.push(nervix_primitives::task::spawn(async move {
                        nervix_primitives::task::yield_now().await;
                        // Recorded before the last root resolves, so a drain that reads the batch
                        // resolved reads its roots afterwards.
                        if unresolved.fetch_sub(1, Ordering::SeqCst) == 1 {
                            progress.resolved_batches.fetch_add(1, Ordering::SeqCst);
                        }
                        root.ack_success();
                    }));
                }
                for resolution in resolutions {
                    resolution
                        .await
                        .assured("a root's resolution task does not panic");
                }
            }
        });
        let observer = nervix_primitives::task::spawn({
            let trackers = trackers.clone();
            let progress = progress.clone();
            async move {
                for _ in 0..DRAIN_OBSERVATIONS {
                    nervix_primitives::task::yield_now().await;
                    let resolved = progress.resolved_batches.load(Ordering::SeqCst);
                    let outstanding = trackers.domain_outstanding_for_ownership_handoff();
                    let confirmed = progress.confirmed_batches.load(Ordering::SeqCst);
                    if outstanding == 0 {
                        assert!(
                            confirmed >= resolved,
                            "a drain saw no outstanding work while a resolved batch waited for \
                             its transport to confirm it"
                        );
                    }
                }
            }
        });

        // The ingestor closes once its one batch is settled, which ends the loop without a stop.
        loop_task
            .await
            .assured("the host loop ends when its ingestor closes");
        graph
            .await
            .assured("the graph ends once it resolved the batch");
        observer
            .await
            .assured("the drain observer ends after its reads");
        drop(shutdown);

        assert_eq!(progress.confirmed_batches.load(Ordering::SeqCst), 1);
        assert_eq!(
            trackers.domain_outstanding_for_ownership_handoff(),
            0,
            "the batch's work is released once its ingestor confirmed it"
        );
        assert_eq!(trackers.ingestor_outstanding_for_ownership_handoff(), 0);
    });
}

#[test]
fn shuttle_a_drain_waits_for_the_transport_to_confirm_a_resolved_batch() {
    check_random(drain_observing_a_confirmation, 1_000);
    check_pct(drain_observing_a_confirmation, 1_000, 3);
}

/// The payload the refusing host's codec stand-in refuses, the one at position zero.
const REFUSED_PAYLOAD: [u8; 1] = [0];

/// A host that consumes each payload its codec stand-in refuses through the runtime's batch roots,
/// as the ingestor host consumes a decode rejection, and hands the roots of the rest to the check's
/// graph, which resolves them.
struct RefusingGraphHost {
    trackers: IngestorAckRootTrackers,
    roots: mpsc::Sender<Vec<AckSet>>,
    /// The batch's roots no one has begun to resolve yet.
    unresolved: StdArc<AtomicUsize>,
    progress: StdArc<ConfirmationProgress>,
    shutdown: watch::Receiver<bool>,
}

#[async_trait]
impl IngestorLoopServices for RefusingGraphHost {
    fn connector_host(&self) -> nervix_connector::IngestorHost {
        nervix_connector_fake::FakeIngestorHost::default().host()
    }

    fn transport_reports(&self) -> Box<dyn IngestorTransportReports> {
        Box::new(NeverServiced)
    }

    fn record_read(&self, _outcome: nervix_connector::IngestorReadOutcome) {}
    fn record_read_payloads(&self, _payloads: usize, _bytes: u64) {}

    async fn intake_unacknowledged(
        &mut self,
        _messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<()> {
        panic!("the check's ingestor reads in an acknowledged mode");
    }

    async fn intake_acknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<IngestorBatchAcknowledgement> {
        self.unresolved.store(messages.len(), Ordering::SeqCst);
        let mut roots = BatchRoots::new(&self.trackers, messages.len());
        let mut dispatched = Vec::with_capacity(messages.len());
        for message in &messages {
            if message.payload != REFUSED_PAYLOAD.as_slice() {
                dispatched.push(roots.dispatched());
                continue;
            }
            // A refused payload's root resolves once the ingestor's own arms are done with it, here
            // at once, so the batch is recorded resolved once its root exists: a drain that reads
            // the batch resolved reads that root afterwards.
            roots.dispatched().ack_success();
            if self.unresolved.fetch_sub(1, Ordering::SeqCst) == 1 {
                self.progress
                    .resolved_batches
                    .fetch_add(1, Ordering::SeqCst);
            }
        }
        if !dispatched.is_empty() {
            self.roots
                .send(dispatched)
                .await
                .assured("the graph receives the one batch the check reads");
        }
        Ok(IngestorBatchAcknowledgement::new(
            roots.acknowledgement(self.shutdown.clone(), None),
        ))
    }

    async fn flush(&mut self) -> IngestorIntakeResult<()> {
        Ok(())
    }

    async fn replay_buffered(&mut self) -> IngestorIntakeResult<bool> {
        Ok(false)
    }

    fn next_flush(&self) -> Option<Instant> {
        None
    }

    fn should_suspend_intake(&self) -> bool {
        false
    }

    async fn wait_for_quiesce_change(&mut self) {
        std::future::pending::<()>().await;
    }

    async fn wait_until_not_suspended(&mut self) {
        std::future::pending::<()>().await;
    }

    async fn wait_until_active(&mut self) -> bool {
        true
    }

    fn mark_ready(&self) {}
    fn mark_unready(&self) {}
    fn record_transport_failure(&self, error: &Report<IngestorError>, _retry_after: Duration) {
        let reason = ingestor_failure_reason(error);
        panic!("the check's transport confirms every acknowledgement, but it failed: {reason}");
    }
    fn clear_transient_error(&self) {}
    fn report_error(&self, message: String) {
        panic!("the check's ingestor reported an unexpected error: {message}");
    }
    fn record_acknowledgement(&self, outcome: &IngestorAcknowledgementOutcome) {
        if let IngestorAcknowledgementOutcome::Failed { .. }
        | IngestorAcknowledgementOutcome::TimedOut { .. } = outcome
        {
            panic!("a consumed payload never fails its batch, but the batch failed: {outcome:?}");
        }
    }
    fn record_transport_settlement(
        &self,
        _operation: IngestorSettlementOperation,
        _outcome: IngestorSettlementOutcome,
        _elapsed: Duration,
    ) {
    }
    fn record_resume(&self, _outcome: IngestorResumeOutcome) {}
    fn record_suspend(&self, _cause: IngestorSuspendCause) {}
    fn record_transport_redeliveries(&self, positions: usize) {
        panic!("a replayable check ingestor discarded {positions} positions after a reconnect");
    }
    fn record_oversized_payloads(&self, payloads: NonZeroUsize) {
        panic!("a check ingestor whose payloads all fit dropped {payloads} for their size");
    }
    fn record_unconfirmed_stop(&self, positions: usize) {
        panic!("the check's ingestor closes on its own, but {positions} positions were left");
    }
}

/// A drain observes the domain at any point while the host consumes the refused payload of a
/// batch, the graph resolves the root of every other payload in it, and the ingestor's transport
/// takes a round trip to confirm the batch. `queue` is the batch's positions, and the payload at
/// position zero is the refused one.
fn drain_observing_a_batch_with_a_refused_payload(queue: &'static [u64]) {
    shuttle::future::block_on(async move {
        let trackers = IngestorAckRootTrackers::detached();
        let progress = StdArc::new(ConfirmationProgress::default());
        let unresolved = StdArc::new(AtomicUsize::new(0));
        let (roots, mut batch_roots) = mpsc::channel(1);
        let (shutdown, shutdown_rx) = watch::channel(false);
        let retry = ParsedRetryPolicy {
            backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(1),
        };
        let policy = BrokerIngestorPolicy {
            unacknowledged_poll_batch: NonZeroUsize::MIN,
            acknowledgement: IngestorAckPolicy::Parallel {
                max_in_flight: NonZeroUsize::new(2).assured("two is a nonzero batch bound"),
                batch_timeout: Duration::from_millis(1),
                timeout: Duration::from_secs(1),
                retry,
            },
            retry,
            position_class: PositionClass::Replayable,
            supports_rate_limit_return: false,
        };
        let loop_task = nervix_primitives::task::spawn(run_ingestor_instance_with_retry(
            ConfirmingChannelIngestor {
                queue: queue.to_vec(),
                progress: progress.clone(),
            },
            IngestorLoopHost::new(RefusingGraphHost {
                trackers: trackers.clone(),
                roots,
                unresolved: unresolved.clone(),
                progress: progress.clone(),
                shutdown: shutdown_rx.clone(),
            }),
            policy,
            shutdown_rx,
            nervix_connector::RetryBackoffSettings::default(),
        ));
        let graph = nervix_primitives::task::spawn({
            let progress = progress.clone();
            async move {
                // A batch whose every payload was refused hands the graph nothing, and the host's
                // sender goes once its ingestor closes.
                let Some(roots) = batch_roots.recv().await else {
                    return;
                };
                let mut resolutions = Vec::with_capacity(roots.len());
                for root in roots {
                    let unresolved = unresolved.clone();
                    let progress = progress.clone();
                    resolutions.push(nervix_primitives::task::spawn(async move {
                        nervix_primitives::task::yield_now().await;
                        if unresolved.fetch_sub(1, Ordering::SeqCst) == 1 {
                            progress.resolved_batches.fetch_add(1, Ordering::SeqCst);
                        }
                        root.ack_success();
                    }));
                }
                for resolution in resolutions {
                    resolution
                        .await
                        .assured("a root's resolution task does not panic");
                }
            }
        });
        let observer = nervix_primitives::task::spawn({
            let trackers = trackers.clone();
            let progress = progress.clone();
            async move {
                for _ in 0..DRAIN_OBSERVATIONS {
                    nervix_primitives::task::yield_now().await;
                    let resolved = progress.resolved_batches.load(Ordering::SeqCst);
                    let outstanding = trackers.domain_outstanding_for_ownership_handoff();
                    let confirmed = progress.confirmed_batches.load(Ordering::SeqCst);
                    if outstanding == 0 {
                        assert!(
                            confirmed >= resolved,
                            "a drain saw no outstanding work while a batch whose refused payload \
                             was consumed waited for its transport to confirm it"
                        );
                    }
                }
            }
        });

        // The ingestor closes once its one batch is settled, which ends the loop without a stop.
        loop_task
            .await
            .assured("the host loop ends when its ingestor closes");
        graph
            .await
            .assured("the graph ends once it resolved the batch");
        observer
            .await
            .assured("the drain observer ends after its reads");
        drop(shutdown);

        assert_eq!(
            progress.confirmed_batches.load(Ordering::SeqCst),
            1,
            "the batch is confirmed, never rejected, with its refused payload"
        );
        assert_eq!(
            trackers.domain_outstanding_for_ownership_handoff(),
            0,
            "the batch's work is released once its ingestor confirmed it"
        );
        assert_eq!(trackers.ingestor_outstanding_for_ownership_handoff(), 0);
    });
}

#[test]
fn shuttle_a_drain_waits_for_the_transport_to_confirm_a_batch_with_a_refused_payload() {
    for queue in [[0].as_slice(), [0, 1].as_slice()] {
        check_random(
            move || drain_observing_a_batch_with_a_refused_payload(queue),
            1_000,
        );
        check_pct(
            move || drain_observing_a_batch_with_a_refused_payload(queue),
            1_000,
            3,
        );
    }
}

/// Sparse global indices share a logical ingestor while each loop retains its own intake lifetime.
fn instance_unit_handoff() {
    shuttle::future::block_on(async {
        let domain = DomainName::try_from("instances").assured("valid domain");
        let connector = IngestorName::try_from("ingestor").assured("valid ingestor");
        let metrics = RuntimeMetrics::default();
        let make_control = |index| {
            Arc::new(IngestorQuiesceControl::new(
                IngestQuiesceMode::Suspend,
                metrics.clone(),
                metrics.register_ingestor_quiesce(
                    &domain,
                    &connector,
                    Unit::try_instance(index)
                        .assured("the fixture index fits the execution-unit range"),
                    None,
                    nervix_models::IngestorEntityKind::Http(
                        nervix_models::HttpIngestorEntity::Endpoint,
                    ),
                ),
            ))
        };
        let start = |control: Arc<IngestorQuiesceControl>| {
            let (messages, receiver) = mpsc::channel(4);
            let (completed, dispatches) = mpsc::channel(4);
            let (engaged, engagement) = oneshot::channel();
            let (shutdown, shutdown_rx) = watch::channel(false);
            let host = ChannelHost {
                quiesce_observation: control.observation(),
                quiesce: control,
                replay_messages: None,
                dispatch_started: None,
                finish_dispatch: None,
                engagement_observed: Some(engaged),
                dispatched: StdArc::new(AtomicUsize::new(0)),
                dispatch_completed: Some(completed),
            };
            let task = nervix_primitives::task::spawn(run_ingestor_instance_with_retry(
                ChannelIngestor::new(receiver),
                IngestorLoopHost::new(host),
                BrokerIngestorPolicy {
                    unacknowledged_poll_batch: NonZeroUsize::MIN,
                    acknowledgement: IngestorAckPolicy::None,
                    retry: crate::runtime::reconnect_backoff::reconnect_policy(
                        nervix_models::DataPlaneSettings::default(),
                    ),
                    position_class: PositionClass::None,
                    supports_rate_limit_return: false,
                },
                shutdown_rx,
                nervix_connector::RetryBackoffSettings::default(),
            ));
            (messages, dispatches, engagement, shutdown, task)
        };
        let ending = make_control(0);
        let sibling = make_control(2);
        let (messages, mut dispatches, engagement, stop, task) = start(ending.clone());
        let (other_messages, mut other_dispatches, _other_engagement, other_stop, other_task) =
            start(sibling.clone());
        send_message(&messages, 1).await;
        send_message(&other_messages, 1).await;
        assert_eq!(dispatches.recv().await, Some(1));
        assert_eq!(other_dispatches.recv().await, Some(1));
        let handoff = nervix_primitives::task::spawn({
            let ending = ending.clone();
            async move {
                ending.engage(IngestorQuiesceCause::OwnershipHandoff);
            }
        });
        engagement
            .await
            .assured("the ending loop observes its own handoff");
        send_message(&other_messages, 2).await;
        assert_eq!(other_dispatches.recv().await, Some(2));
        assert!(!sibling.is_quiesced());
        stop.send_replace(true);
        task.await.assured(JOIN);
        handoff.await.assured(JOIN);
        ending.terminate(IngestorQuiesceEnd::Stopped);

        let replacement = make_control(0);
        let (
            replacement_messages,
            mut replacement_dispatches,
            _replacement_engagement,
            replacement_stop,
            replacement_task,
        ) = start(replacement.clone());
        let release = nervix_primitives::task::spawn(async move {
            ending.release(IngestorQuiesceCause::OwnershipHandoff);
        });
        send_message(&replacement_messages, 3).await;
        send_message(&other_messages, 3).await;
        assert_eq!(replacement_dispatches.recv().await, Some(1));
        assert_eq!(other_dispatches.recv().await, Some(3));
        assert!(!replacement.is_quiesced());
        release.await.assured(JOIN);
        replacement_stop.send_replace(true);
        other_stop.send_replace(true);
        replacement_task.await.assured(JOIN);
        other_task.await.assured(JOIN);
    });
}

#[test]
fn shuttle_an_instance_handoff_leaves_a_sibling_running_and_cannot_release_its_replacement() {
    check_random(instance_unit_handoff, 500);
    check_pct(instance_unit_handoff, 500, 3);
}

/// A connector that reports its own connection keeps a task beside its reads for as long as its
/// instance lives. That task waits for the end of the instance its handle hands it while the host
/// loop reads, takes a message in and meets a stop at any point, and the connector publishes its
/// status through the same handle meanwhile.
fn instance_end_beside_a_stopping_loop() {
    shuttle::future::block_on(async move {
        let node = nervix_connector_fake::FakeIngestorHost::default();
        let handle = node.host();
        let (transport, receiver) = mpsc::channel(1);
        let mut connector = ChannelIngestor::new(receiver);
        connector.status_retry = Some(Duration::from_millis(1));
        let driven = connector.observations.clone();
        let instance_end = handle.cancellation();
        let beside_reads = nervix_primitives::task::spawn(async move {
            instance_end.cancelled().await;
            // What the loop had done with the connector by the time its instance ended for it.
            driven.lock().closes
        });
        let events = ReadLog::new();
        let control = Arc::new(HostControl::new());
        let (shutdown, shutdown_rx) = watch::channel(false);
        let loop_task = nervix_primitives::task::spawn(run_ingestor_instance_with_retry(
            connector,
            IngestorLoopHost::new(RecordingHost::new(events.clone(), control.clone()).driving(
                crate::runtime::ingestors::connector_host::IngestorConnectorHost::new(
                    handle,
                    node.instance_end(),
                ),
            )),
            gathering_policy(1),
            shutdown_rx,
            nervix_connector::RetryBackoffSettings::default(),
        ));
        let deliverer = nervix_primitives::task::spawn(async move {
            // The ingestor drops its transport once the loop has stopped, which may come first.
            let sent = transport.send(ChannelMessage::new(1, vec![1])).await;
            (transport, sent.is_ok())
        });

        shutdown.send_replace(true);
        loop_task.await.assured(JOIN);
        let closes_at_instance_end = beside_reads
            .await
            .assured("the connector's own task ends once its instance has ended");
        let _transport = deliverer
            .await
            .assured("the deliverer ends once it sent its message or the ingestor stopped");

        assert_eq!(
            closes_at_instance_end, 1,
            "the instance ended for its connector only after the loop had closed the connector"
        );
        assert!(
            node.instance_end().is_cancelled(),
            "the loop that let its host go ended the instance"
        );
        assert_eq!(
            node.observations().transient_error,
            None,
            "the connector withdrew what it published through its handle once it had resumed"
        );
    });
}

#[test]
fn shuttle_a_connectors_instance_ends_for_it_only_after_its_host_loop_closed_it() {
    check_random(instance_end_beside_a_stopping_loop, 500);
    check_pct(instance_end_beside_a_stopping_loop, 500, 3);
}

/// Quiesce changes at any point of a broker loop whose transport fails at every kind of operation
/// in turn, and a stop after them when `stops`.
fn failures_beside_quiesce_changes(stops: bool) {
    shuttle::future::block_on(async move {
        let observations = Arc::new(nervix_primitives::sync::blocking::Mutex::new(
            nervix_connector_fake::IngestorObservations::default(),
        ));
        let failed = |error| Err(Report::new(error));
        let connector_name = "fake";
        let mut connector = ChannelIngestor::empty(observations.clone());
        connector.resume_results = [
            failed(IngestorError::Resume {
                connector: connector_name,
            }),
            failed(IngestorError::Resume {
                connector: connector_name,
            }),
        ]
        .into();
        connector.failed_reads_left = 1;
        connector.resume_required = true;
        connector
            .queued()
            .push_back(ChannelMessage::new(0, vec![0]));
        connector
            .queued()
            .push_back(ChannelMessage::new(1, vec![1]));
        connector.replay_rejected = true;
        connector.acknowledge_results = [
            Err(Report::new(IngestorError::Acknowledge {
                connector: connector_name,
            })),
            Ok(()),
            Err(Report::new(IngestorError::Acknowledge {
                connector: connector_name,
            })),
        ]
        .into();
        let changed = Arc::new(Notify::new());
        let mut host = super::tests::FakeHost::running(observations.clone());
        host.quiesce_change = Some(changed.clone());
        let lifecycle = host.lifecycle.clone();
        let (shutdown, shutdown_rx) = watch::channel(false);
        let mut policy = sequential_policy(PositionClass::Replayable);
        policy.retry = ParsedRetryPolicy {
            backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(40),
        };
        let loop_task = nervix_primitives::task::spawn(run_ingestor_instance_with_retry(
            connector,
            IngestorLoopHost::new(host),
            policy,
            shutdown_rx,
            nervix_connector::RetryBackoffSettings::default(),
        ));
        let disturber = nervix_primitives::task::spawn(async move {
            for _ in 0..3 {
                changed.notify_one();
                nervix_primitives::task::yield_now().await;
            }
            if stops {
                shutdown.send_replace(true);
            }
            shutdown
        });
        loop_task.await.assured(JOIN);
        let _shutdown = disturber
            .await
            .assured("the disturbing task ends after its last change");

        let mut shown = Vec::new();
        for (_, wait) in &lifecycle.lock().transport_failures {
            shown.push(*wait);
        }
        let expected = [
            10, 20, // both failed resumes
            40, // the failed read
            40, // the reconnect the next read asked for
            40, 40, // the first message's failed acknowledgement, and its wait
            10, 10, // the second's, after the first was accepted
        ]
        .map(Duration::from_millis);
        if stops {
            assert!(
                expected.starts_with(&shown),
                "a stopped loop waited by its policy until it stopped: {shown:?}"
            );
        } else {
            assert_eq!(
                shown, expected,
                "no quiesce change restarts, skips or repeats a wait of the cadence"
            );
        }
        assert_eq!(observations.lock().closes, 1);
    });
}

#[test]
fn shuttle_every_failed_attempt_waits_on_the_one_cadence_beside_quiesce_changes_and_a_stop() {
    for stops in [false, true] {
        check_random(move || failures_beside_quiesce_changes(stops), 500);
        check_pct(move || failures_beside_quiesce_changes(stops), 500, 3);
    }
}

/// What ends a broker resume's wait for what its host announces.
#[derive(Clone, Copy, Debug)]
enum EndsTheWait {
    /// The announcement arrives.
    Announcement,
    /// The ingestor's quiesce control changes.
    QuiesceChange,
    /// The ingestor stops.
    Stop,
}

/// How many turns the check gives the loop to record its waiting resume.
const WAITING_TURNS: usize = 1024;

/// Counts the registrations a loop let go of, as it lets go of the one it waited on once the wait
/// ends or the loop stops.
struct LetGo(StdArc<AtomicUsize>);

impl Drop for LetGo {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

/// A broker resume that waits for what its host announces, which `ends` ends while the loop may be
/// anywhere between the resume and its wait. A quiesce change before the resume restarts the
/// resume instead, so the check changes the quiesce control only once the resume waits.
fn a_waiting_resume_meets(ends: EndsTheWait) {
    shuttle::future::block_on(async move {
        let observations = Arc::new(nervix_primitives::sync::blocking::Mutex::new(
            nervix_connector_fake::IngestorObservations::default(),
        ));
        let (announce, announcement) = oneshot::channel::<()>();
        let let_go = StdArc::new(AtomicUsize::new(0));
        let registration = LetGo(StdArc::clone(&let_go));
        let mut connector = ChannelIngestor::empty(observations.clone());
        connector.resume_results = [Ok(IngestorResume::Waiting {
            until: HostAnnouncement::new(async move {
                let _registration = registration;
                // A sender dropped unsent ends no wait: only a sent announcement does.
                if announcement.await.is_err() {
                    std::future::pending::<()>().await;
                }
            }),
        })]
        .into();
        let changed = Arc::new(Notify::new());
        let mut host = super::tests::FakeHost::running(observations.clone());
        host.quiesce_change = Some(changed.clone());
        let lifecycle = host.lifecycle.clone();
        let (shutdown, shutdown_rx) = watch::channel(false);
        let loop_task = nervix_primitives::task::spawn(run_ingestor_instance_with_retry(
            connector,
            IngestorLoopHost::new(host),
            sequential_policy(PositionClass::Replayable),
            shutdown_rx,
            nervix_connector::RetryBackoffSettings::default(),
        ));
        nervix_primitives::task::yield_now().await;
        match ends {
            EndsTheWait::Announcement => announce
                .send(())
                .assured("the waiting loop keeps the announcement until it arrives"),
            EndsTheWait::QuiesceChange => {
                let mut turns = 0;
                while lifecycle.lock().resumes.is_empty() {
                    turns += 1;
                    assert!(turns < WAITING_TURNS, "the loop never resumed its ingestor");
                    nervix_primitives::task::yield_now().await;
                }
                changed.notify_one();
            }
            EndsTheWait::Stop => {
                shutdown.send_replace(true);
            }
        }
        loop_task.await.assured(JOIN);

        let resumes = lifecycle.lock().resumes.clone();
        match ends {
            // The resume after the wait finds the ingestor ready, and its read finds the transport
            // closed, which ends the loop.
            EndsTheWait::Announcement | EndsTheWait::QuiesceChange => assert_eq!(
                resumes,
                [IngestorResumeOutcome::Waiting, IngestorResumeOutcome::Ready],
                "{ends:?} resumes the waiting ingestor once"
            ),
            // Nothing else ends the wait, and no timer resumes the ingestor before it stops. A stop
            // that meets the loop before its resume ends it before it resumes at all.
            EndsTheWait::Stop => assert!(
                resumes.is_empty() || resumes == [IngestorResumeOutcome::Waiting],
                "a stopped loop does not resume its waiting ingestor again: {resumes:?}"
            ),
        }
        assert!(lifecycle.lock().transport_failures.is_empty());
        // Whatever ended the wait, the loop that ended keeps no registration waiting.
        assert_eq!(
            let_go.load(Ordering::Relaxed),
            1,
            "the loop let go of its registration"
        );
    });
}

/// A broker resume that waits for what its host announces is resumed once for the announcement or
/// a quiesce change, and a stop ends the loop without resuming it, wherever each meets the loop.
/// The loop keeps no registration once it has ended.
#[test]
fn shuttle_a_waiting_broker_resume_ends_only_for_its_announcement_a_quiesce_change_or_a_stop() {
    for ends in [
        EndsTheWait::Announcement,
        EndsTheWait::QuiesceChange,
        EndsTheWait::Stop,
    ] {
        check_random(move || a_waiting_resume_meets(ends), 200);
        check_pct(move || a_waiting_resume_meets(ends), 200, 3);
    }
}

/// Which concurrent lifecycle event meets a broker loop while it settles, returns and pauses.
#[derive(Clone, Copy, Debug)]
enum PauseReturnDisturbance {
    /// A stop ends the pause wait at once without waiting for the pacing timer.
    Stop,
    /// A quiesce suspends and resumes during the pause, then the pacing timer releases the rest.
    Quiesce,
    /// An alteration suspends and stops the retiring copy during the pause.
    Alter,
}

#[derive(Debug, Default)]
struct ReturnLoopState {
    return_in_flight: bool,
    return_answered_before_next_read: bool,
    read_while_return_in_flight: bool,
    dispatched: Vec<u64>,
    acknowledged: Vec<u64>,
    returned: Vec<Vec<u64>>,
    returned_counter: usize,
    hold_started: usize,
    hold_ended: usize,
    read_underway_during_hold: bool,
    read_underway: bool,
}

struct ReturningBrokerIngestor {
    queue: std::collections::VecDeque<ChannelMessage>,
    state: Arc<nervix_primitives::sync::blocking::Mutex<ReturnLoopState>>,
    return_started: Arc<Notify>,
}

impl nervix_connector::ConnectorDeclarations for ReturningBrokerIngestor {
    const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames =
        nervix_models::defined_names(nervix_models::ConnectorKind::Kafka);
}

impl IngestorConnector for ReturningBrokerIngestor {
    const KIND: nervix_models::IngestorEntityKind =
        nervix_models::IngestorEntityKind::Kafka(nervix_models::KafkaIngestorEntity::Topic);
    type Plan = ();

    async fn open(
        _plan: Self::Plan,
        _host: &nervix_connector::IngestorHost,
        _instance_index: u64,
    ) -> IngestorResult<Self> {
        Err(Report::new(IngestorError::Open {
            connector: "returning",
        }))
    }
}

#[async_trait]
impl BrokerIngestorConnector for ReturningBrokerIngestor {
    type Message = ChannelMessage;
    type Position = u64;

    async fn next_batch(
        &mut self,
        _host: &nervix_connector::IngestorHost,
        request: IngestorBatchRequest,
        _cancellation: &IngestorReadCancellation,
    ) -> IngestorResult<IngestorBatch<Self::Message>> {
        {
            let mut state = self.state.lock();
            if state.return_in_flight {
                state.read_while_return_in_flight = true;
            }
            if !state.returned.is_empty() && !state.return_in_flight {
                state.return_answered_before_next_read = true;
            }
        }
        nervix_primitives::task::yield_now().await;
        if self.queue.is_empty() {
            return Ok(IngestorBatch::Closed);
        }
        let take = self.queue.len().min(request.max_messages.get());
        let batch = self.queue.drain(..take).collect();
        Ok(IngestorBatch::Messages(batch))
    }

    async fn acknowledge(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        nervix_primitives::task::yield_now().await;
        self.state.lock().acknowledged.extend_from_slice(positions);
        Ok(())
    }

    async fn reject(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        panic!("a pause return must never reject returned positions: {positions:?}");
    }

    async fn return_positions(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        {
            let mut state = self.state.lock();
            state.return_in_flight = true;
        }
        self.return_started.notify_one();
        nervix_primitives::task::yield_now().await;
        for &position in positions.iter().rev() {
            self.queue.push_front(ChannelMessage::new(
                position,
                vec![u8::try_from(position).verified("test positions fit in u8")],
            ));
        }
        {
            let mut state = self.state.lock();
            state.returned.push(positions.to_vec());
            state.return_in_flight = false;
        }
        Ok(())
    }
}

struct SplittingReturnHost {
    state: Arc<nervix_primitives::sync::blocking::Mutex<ReturnLoopState>>,
    quiesce_rx: watch::Receiver<(u64, bool)>,
    hold_started: Arc<Notify>,
    split_once: bool,
}

struct ImmediateAck;

#[async_trait]
impl nervix_connector::IngestorBatchAcknowledgementServices for ImmediateAck {
    async fn wait(&mut self, _timeout: Duration) -> IngestorAcknowledgementOutcome {
        nervix_primitives::task::yield_now().await;
        IngestorAcknowledgementOutcome::Acknowledged
    }
}

#[async_trait]
impl IngestorLoopServices for SplittingReturnHost {
    fn connector_host(&self) -> nervix_connector::IngestorHost {
        nervix_connector_fake::FakeIngestorHost::default().host()
    }

    fn transport_reports(&self) -> Box<dyn IngestorTransportReports> {
        Box::new(NeverServiced)
    }

    fn record_read(&self, _outcome: nervix_connector::IngestorReadOutcome) {}
    fn record_read_payloads(&self, _payloads: usize, _bytes: u64) {}

    async fn intake_unacknowledged(
        &mut self,
        _messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<()> {
        unreachable!("this check drives acknowledged splitting intake")
    }

    async fn intake_acknowledged(
        &mut self,
        _messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<IngestorBatchAcknowledgement> {
        unreachable!("a returning transport drives intake_acknowledged_splitting")
    }

    async fn intake_acknowledged_splitting(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<SplitAcknowledgedIntake> {
        let should_pause = !self.split_once;
        self.split_once = true;
        let pause_deadline = Instant::now() + Duration::from_secs(60);
        let split = nervix_rate_limit::split_read::<(), Instant, std::convert::Infallible>(
            messages.len(),
            |index| {
                if should_pause && index >= 2 {
                    Ok(nervix_rate_limit::ReadMessageVerdict::Paused(
                        pause_deadline,
                    ))
                } else {
                    Ok(nervix_rate_limit::ReadMessageVerdict::Accepted)
                }
            },
        )
        .assured("infallible test split never fails");
        {
            let mut state = self.state.lock();
            for &index in &split.accepted {
                let position = u64::from(messages[index].payload[0]);
                state.dispatched.push(position);
            }
        }
        let consumed = split.prefix_len();
        let pause_until = split.returned.map(|suffix| suffix.pause);
        let acknowledgement =
            (consumed > 0).then(|| IngestorBatchAcknowledgement::new(ImmediateAck));
        Ok(SplitAcknowledgedIntake {
            split: IngestorRateLimitSplit {
                consumed,
                pause_until,
            },
            acknowledgement,
        })
    }

    async fn flush(&mut self) -> IngestorIntakeResult<()> {
        Ok(())
    }

    async fn replay_buffered(&mut self) -> IngestorIntakeResult<bool> {
        Ok(false)
    }

    fn next_flush(&self) -> Option<Instant> {
        None
    }

    fn should_suspend_intake(&self) -> bool {
        self.quiesce_rx.borrow().1
    }

    fn begin_read(&mut self) -> bool {
        if self.should_suspend_intake() {
            return false;
        }
        self.state.lock().read_underway = true;
        true
    }

    fn end_read(&mut self) {
        self.state.lock().read_underway = false;
    }

    async fn wait_for_quiesce_change(&mut self) {
        self.quiesce_rx
            .changed()
            .await
            .discarded("the driver owns the quiesce channel for the test lifetime");
    }

    async fn wait_until_not_suspended(&mut self) {
        self.quiesce_rx
            .wait_for(|(_, suspended)| !*suspended)
            .await
            .discarded("the driver owns the quiesce channel for the test lifetime");
    }

    async fn wait_until_active(&mut self) -> bool {
        true
    }

    fn mark_ready(&self) {}
    fn mark_unready(&self) {}
    fn record_transport_failure(&self, error: &Report<IngestorError>, _retry_after: Duration) {
        panic!("unexpected transport failure: {error:#}");
    }
    fn clear_transient_error(&self) {}
    fn report_error(&self, message: String) {
        panic!("unexpected error: {message}");
    }
    fn record_acknowledgement(&self, _outcome: &IngestorAcknowledgementOutcome) {}
    fn record_transport_settlement(
        &self,
        _operation: IngestorSettlementOperation,
        _outcome: IngestorSettlementOutcome,
        _elapsed: Duration,
    ) {
    }
    fn record_resume(&self, _outcome: IngestorResumeOutcome) {}
    fn record_suspend(&self, _cause: IngestorSuspendCause) {}
    fn record_transport_redeliveries(&self, positions: usize) {
        panic!("pause return must not count {positions} transport redeliveries");
    }
    fn record_oversized_payloads(&self, payloads: NonZeroUsize) {
        panic!("unexpected oversized payloads: {payloads}");
    }
    fn record_unconfirmed_stop(&self, _positions: usize) {}

    fn record_rate_limit_hold_started(&self) {
        let mut state = self.state.lock();
        state.hold_started += 1;
        if state.read_underway {
            state.read_underway_during_hold = true;
        }
        drop(state);
        self.hold_started.notify_one();
    }

    fn record_rate_limit_hold_ended(&self, _held: Duration) {
        self.state.lock().hold_ended += 1;
    }

    fn record_rate_limit_returned(&self, messages: usize) {
        self.state.lock().returned_counter += messages;
    }
}

fn pause_and_return_meets(disturbance: PauseReturnDisturbance) {
    shuttle::future::block_on(async move {
        clear_triggers();
        let state = Arc::new(nervix_primitives::sync::blocking::Mutex::new(
            ReturnLoopState::default(),
        ));
        let (quiesce_tx, quiesce_rx) = watch::channel((0u64, false));
        let hold_started = Arc::new(Notify::new());
        let return_started = Arc::new(Notify::new());
        let connector = ReturningBrokerIngestor {
            queue: [1u64, 2, 3, 4]
                .into_iter()
                .map(|p| ChannelMessage::new(p, vec![u8::try_from(p).verified("fits")]))
                .collect(),
            state: state.clone(),
            return_started: return_started.clone(),
        };
        let host = SplittingReturnHost {
            state: state.clone(),
            quiesce_rx,
            hold_started: hold_started.clone(),
            split_once: false,
        };
        let (shutdown, shutdown_rx) = watch::channel(false);
        let retry = ParsedRetryPolicy {
            backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(1),
        };
        let policy = BrokerIngestorPolicy {
            unacknowledged_poll_batch: NonZeroUsize::MIN,
            acknowledgement: IngestorAckPolicy::Parallel {
                max_in_flight: NonZeroUsize::new(4).assured("4 is nonzero"),
                batch_timeout: Duration::from_millis(1),
                timeout: Duration::from_secs(1),
                retry,
            },
            retry,
            position_class: PositionClass::Replayable,
            supports_rate_limit_return: true,
        };
        let loop_task = nervix_primitives::task::spawn(run_ingestor_instance_with_retry(
            connector,
            IngestorLoopHost::new(host),
            policy,
            shutdown_rx,
            nervix_connector::RetryBackoffSettings::default(),
        ));
        let driver = nervix_primitives::task::spawn(async move {
            match disturbance {
                PauseReturnDisturbance::Stop => {
                    return_started.notified().await;
                    nervix_primitives::task::yield_now().await;
                    // Stopping must end the pause wait immediately without triggering timers.
                    shutdown.send_replace(true);
                }
                PauseReturnDisturbance::Quiesce => {
                    hold_started.notified().await;
                    quiesce_tx.send_modify(|(generation, suspended)| {
                        *generation += 1;
                        *suspended = true;
                    });
                    nervix_primitives::task::yield_now().await;
                    quiesce_tx.send_modify(|(generation, suspended)| {
                        *generation += 1;
                        *suspended = false;
                    });
                    trigger_timeouts(|labels| labels.get::<AllowanceDeadline>().is_some());
                }
                PauseReturnDisturbance::Alter => {
                    hold_started.notified().await;
                    quiesce_tx.send_modify(|(generation, suspended)| {
                        *generation += 1;
                        *suspended = true;
                    });
                    nervix_primitives::task::yield_now().await;
                    shutdown.send_replace(true);
                }
            }
            (shutdown, quiesce_tx)
        });
        loop_task.await.assured(JOIN);
        let (_shutdown, _quiesce_tx) = driver.await.assured("driver task completes");

        let observed = state.lock();
        assert!(
            !observed.read_while_return_in_flight,
            "the next read must never start before return_positions has answered"
        );
        assert!(
            !observed.read_underway_during_hold,
            "no read may be counted underway during the pause wait"
        );
        assert_eq!(
            observed.hold_started, observed.hold_ended,
            "every started pause wait ends cleanly"
        );
        match disturbance {
            PauseReturnDisturbance::Stop | PauseReturnDisturbance::Alter => {
                assert_eq!(
                    observed.dispatched,
                    vec![1, 2],
                    "only the accepted prefix is dispatched; returned records 3 and 4 are never \
                     dispatched when stopped or altered during pause"
                );
                assert_eq!(
                    observed.acknowledged,
                    vec![1, 2],
                    "only accepted prefix positions are acknowledged; returned positions never are"
                );
                assert_eq!(observed.returned, vec![vec![3, 4]]);
                assert_eq!(observed.returned_counter, 2);
            }
            PauseReturnDisturbance::Quiesce => {
                assert_eq!(
                    observed.dispatched,
                    vec![1, 2, 3, 4],
                    "every accepted message is dispatched exactly once after quiesce ends"
                );
                assert_eq!(observed.acknowledged, vec![1, 2, 3, 4]);
                assert_eq!(observed.returned, vec![vec![3, 4]]);
                assert_eq!(observed.returned_counter, 2);
                assert!(
                    observed.return_answered_before_next_read,
                    "return_positions answered before the next read began"
                );
            }
        }
    });
}

#[test]
fn shuttle_a_pause_and_return_preserve_prefix_return_order_and_immediate_stop() {
    for disturbance in [
        PauseReturnDisturbance::Stop,
        PauseReturnDisturbance::Quiesce,
        PauseReturnDisturbance::Alter,
    ] {
        check_random(move || pause_and_return_meets(disturbance), 200);
        check_pct(move || pause_and_return_meets(disturbance), 200, 3);
    }
}
