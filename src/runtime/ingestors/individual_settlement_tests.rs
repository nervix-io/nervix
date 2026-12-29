//! Unit tests for `IngestorSettlement::Individual` split-batch settlement on the stop-and-return
//! path.
//!
//! Layer: test harness.
//! - **Owns.** Ingestor and host doubles exercising `handle_individual_splitting_batch` so
//!   independently settled `ACK PARALLEL` batches return their paused suffix immediately and
//!   settle each consumed prefix delivery independently.
//! - **Depends on.** The production broker loop's batch settlement helpers and `connector_tests`'s
//!   fake host and message doubles.
//! - **Must not know.** Broker drivers, registry validation, or placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use super::*;

struct IndividualReturningIngestor {
    acknowledged: Arc<Mutex<Vec<Vec<u64>>>>,
    rejected: Arc<Mutex<Vec<Vec<u64>>>>,
    returned: Arc<Mutex<Vec<Vec<u64>>>>,
    returned_before_prefix_settled: Arc<Mutex<Option<bool>>>,
    prefix_settled: Arc<Mutex<bool>>,
}

impl nervix_connector::ConnectorDeclarations for IndividualReturningIngestor {
    const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames =
        nervix_models::defined_names(nervix_models::ConnectorKind::Nats);
}

impl IngestorConnector for IndividualReturningIngestor {
    const KIND: nervix_models::IngestorEntityKind =
        nervix_models::IngestorEntityKind::Nats(nervix_models::NatsIngestorEntity::Stream);
    type Plan = ();

    async fn open(
        _plan: Self::Plan,
        _host: &nervix_connector::IngestorHost,
        _instance_index: u64,
    ) -> IngestorResult<Self> {
        Err(Report::new(IngestorError::Open { connector: "NATS" }))
    }
}

#[async_trait]
impl BrokerIngestorConnector for IndividualReturningIngestor {
    type Message = FakeMessage;
    type Position = u64;

    const SETTLEMENT: IngestorSettlement = IngestorSettlement::Individual;

    async fn next_batch(
        &mut self,
        _host: &nervix_connector::IngestorHost,
        _request: IngestorBatchRequest,
        _cancellation: &nervix_connector::IngestorReadCancellation,
    ) -> IngestorResult<IngestorBatch<Self::Message>> {
        Ok(IngestorBatch::Closed)
    }

    async fn acknowledge(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        self.acknowledged.lock().push(positions.to_vec());
        *self.prefix_settled.lock() = true;
        Ok(())
    }

    async fn reject(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        self.rejected.lock().push(positions.to_vec());
        *self.prefix_settled.lock() = true;
        Ok(())
    }

    async fn return_positions(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        *self.returned_before_prefix_settled.lock() = Some(!*self.prefix_settled.lock());
        self.returned.lock().push(positions.to_vec());
        Ok(())
    }
}

struct IndividualSplittingFakeHost {
    inner: FakeHost,
    split_at: usize,
    pause_until: Option<Instant>,
    returned_counter: Arc<Mutex<usize>>,
}

#[async_trait]
impl IngestorLoopServices for IndividualSplittingFakeHost {
    fn connector_host(&self) -> nervix_connector::IngestorHost {
        self.inner.connector_host()
    }
    fn transport_reports(&self) -> Box<dyn nervix_connector::IngestorTransportReports> {
        self.inner.transport_reports()
    }
    fn record_read(&self, outcome: nervix_connector::IngestorReadOutcome) {
        self.inner.record_read(outcome);
    }
    fn record_read_payloads(&self, payloads: usize, bytes: u64) {
        self.inner.record_read_payloads(payloads, bytes);
    }
    async fn intake_unacknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<()> {
        self.inner.intake_unacknowledged(messages).await
    }
    async fn intake_acknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<IngestorBatchAcknowledgement> {
        self.inner.intake_acknowledged(messages).await
    }
    async fn intake_acknowledged_individual_splitting(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<SplitIndividualIntake> {
        let consumed = self.split_at.min(messages.len());
        let mut outcomes = Vec::with_capacity(consumed);
        for message in messages.into_iter().take(consumed) {
            let ack = self.inner.intake_acknowledged(vec![message]).await?;
            outcomes.push(IndividualIntakeOutcome::Acknowledged(ack));
        }
        Ok(SplitIndividualIntake {
            split: IngestorRateLimitSplit {
                consumed,
                pause_until: self.pause_until,
            },
            outcomes,
        })
    }
    async fn flush(&mut self) -> IngestorIntakeResult<()> {
        self.inner.flush().await
    }
    async fn replay_buffered(&mut self) -> IngestorIntakeResult<bool> {
        self.inner.replay_buffered().await
    }
    fn next_flush(&self) -> Option<Instant> {
        self.inner.next_flush()
    }
    fn should_suspend_intake(&self) -> bool {
        self.inner.should_suspend_intake()
    }
    async fn wait_for_quiesce_change(&mut self) {
        self.inner.wait_for_quiesce_change().await;
    }
    async fn wait_until_not_suspended(&mut self) {
        self.inner.wait_until_not_suspended().await;
    }
    async fn wait_until_active(&mut self) -> bool {
        self.inner.wait_until_active().await
    }
    fn mark_ready(&self) {
        self.inner.mark_ready();
    }
    fn mark_unready(&self) {
        self.inner.mark_unready();
    }
    fn record_transport_failure(&self, error: &Report<IngestorError>, retry_after: Duration) {
        self.inner.record_transport_failure(error, retry_after);
    }
    fn clear_transient_error(&self) {
        self.inner.clear_transient_error();
    }
    fn report_error(&self, message: String) {
        self.inner.report_error(message);
    }
    fn record_acknowledgement(&self, outcome: &IngestorAcknowledgementOutcome) {
        self.inner.record_acknowledgement(outcome);
    }
    fn record_transport_settlement(
        &self,
        operation: IngestorSettlementOperation,
        outcome: IngestorSettlementOutcome,
        elapsed: Duration,
    ) {
        self.inner
            .record_transport_settlement(operation, outcome, elapsed);
    }
    fn record_resume(&self, outcome: IngestorResumeOutcome) {
        self.inner.record_resume(outcome);
    }
    fn record_suspend(&self, cause: IngestorSuspendCause) {
        self.inner.record_suspend(cause);
    }
    fn record_transport_redeliveries(&self, positions: usize) {
        self.inner.record_transport_redeliveries(positions);
    }
    fn record_oversized_payloads(&self, payloads: NonZeroUsize) {
        self.inner.record_oversized_payloads(payloads);
    }
    fn record_unconfirmed_stop(&self, positions: usize) {
        self.inner.record_unconfirmed_stop(positions);
    }
    fn record_rate_limit_returned(&self, messages: usize) {
        *self.returned_counter.lock() += messages;
    }
}

/// An independently settled `ACK PARALLEL` connector on the stop-and-return path returns the
/// paused suffix immediately and still settles each consumed prefix delivery independently so a
/// failing sibling never rejects a healthy one.
#[nervix_primitives::test]
async fn individual_splitting_batch_settles_prefix_independently_and_returns_paused_suffix() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut inner = FakeHost::running(observations);
    inner.acknowledgements = BTreeMap::from([
        (
            0,
            TestAcknowledgementPlan::Outcome(IngestorAcknowledgementOutcome::Acknowledged),
        ),
        (
            1,
            TestAcknowledgementPlan::Outcome(IngestorAcknowledgementOutcome::Failed {
                reason: "refused".into(),
            }),
        ),
    ]);
    let returned_counter = Arc::new(Mutex::new(0usize));
    let pause_until = Instant::now() + Duration::from_secs(5);
    let mut host = IngestorLoopHost::new(IndividualSplittingFakeHost {
        inner,
        split_at: 2,
        pause_until: Some(pause_until),
        returned_counter: returned_counter.clone(),
    });
    let acknowledged = Arc::new(Mutex::new(Vec::new()));
    let rejected = Arc::new(Mutex::new(Vec::new()));
    let returned = Arc::new(Mutex::new(Vec::new()));
    let returned_before_prefix_settled = Arc::new(Mutex::new(None));
    let mut connector = IndividualReturningIngestor {
        acknowledged: acknowledged.clone(),
        rejected: rejected.clone(),
        returned: returned.clone(),
        returned_before_prefix_settled: returned_before_prefix_settled.clone(),
        prefix_settled: Arc::new(Mutex::new(false)),
    };
    let messages: Vec<FakeMessage> = (0..4)
        .map(|position| FakeMessage::new(position, vec![u8::try_from(position).verified("fits")]))
        .collect();
    let policy = BrokerIngestorPolicy::new(
        IngestorAckPolicy::Parallel {
            max_in_flight: NonZeroUsize::new(4).assured("4 is positive"),
            batch_timeout: Duration::from_millis(10),
            timeout: Duration::from_secs(1),
            retry: retry_policy(),
        },
        PositionClass::BrokerRedelivered,
        nervix_models::DataPlaneSettings::default(),
    )
    .with_rate_limit_return(true);
    let cadence = cadence_of(retry_policy());
    let service = TransportService::new(host.transport_reports(), cadence.clone());

    let disposition = handle_batch(
        &mut connector,
        &mut host,
        &service,
        policy,
        cadence.wait(),
        messages,
    )
    .await;
    assert!(matches!(disposition, BatchDisposition::Retry(_)));
    assert_eq!(*acknowledged.lock(), vec![vec![0]]);
    assert_eq!(*rejected.lock(), vec![vec![1]]);
    assert_eq!(*returned.lock(), vec![vec![2, 3]]);
    assert_eq!(*returned_counter.lock(), 2);
    assert_eq!(*returned_before_prefix_settled.lock(), Some(true));
}

#[nervix_primitives::test]
async fn individual_splitting_batch_pauses_once_all_prefix_deliveries_succeed() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut inner = FakeHost::running(observations);
    inner.acknowledgements = BTreeMap::from([
        (
            0,
            TestAcknowledgementPlan::Outcome(IngestorAcknowledgementOutcome::Acknowledged),
        ),
        (
            1,
            TestAcknowledgementPlan::Outcome(IngestorAcknowledgementOutcome::Acknowledged),
        ),
    ]);
    let returned_counter = Arc::new(Mutex::new(0usize));
    let pause_until = Instant::now() + Duration::from_secs(5);
    let mut host = IngestorLoopHost::new(IndividualSplittingFakeHost {
        inner,
        split_at: 2,
        pause_until: Some(pause_until),
        returned_counter: returned_counter.clone(),
    });
    let acknowledged = Arc::new(Mutex::new(Vec::new()));
    let rejected = Arc::new(Mutex::new(Vec::new()));
    let returned = Arc::new(Mutex::new(Vec::new()));
    let mut connector = IndividualReturningIngestor {
        acknowledged: acknowledged.clone(),
        rejected: rejected.clone(),
        returned: returned.clone(),
        returned_before_prefix_settled: Arc::new(Mutex::new(None)),
        prefix_settled: Arc::new(Mutex::new(false)),
    };
    let messages: Vec<FakeMessage> = (0..4)
        .map(|position| FakeMessage::new(position, vec![u8::try_from(position).verified("fits")]))
        .collect();
    let policy = BrokerIngestorPolicy::new(
        IngestorAckPolicy::Parallel {
            max_in_flight: NonZeroUsize::new(4).assured("4 is positive"),
            batch_timeout: Duration::from_millis(10),
            timeout: Duration::from_secs(1),
            retry: retry_policy(),
        },
        PositionClass::BrokerRedelivered,
        nervix_models::DataPlaneSettings::default(),
    )
    .with_rate_limit_return(true);
    let cadence = cadence_of(retry_policy());
    let service = TransportService::new(host.transport_reports(), cadence.clone());

    let disposition = handle_batch(
        &mut connector,
        &mut host,
        &service,
        policy,
        cadence.wait(),
        messages,
    )
    .await;
    assert!(matches!(disposition, BatchDisposition::PauseUntil(until) if until == pause_until));
    let mut confirmed = acknowledged.lock().clone();
    confirmed.sort();
    assert_eq!(confirmed, vec![vec![0], vec![1]]);
    assert!(rejected.lock().is_empty());
    assert_eq!(*returned.lock(), vec![vec![2, 3]]);
    assert_eq!(*returned_counter.lock(), 2);
}
