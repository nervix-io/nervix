//! Layer: test harness.
//! - **Owns.** Metric and lifecycle checks for empty, failed and staged publish attempts.
//! - **Depends on.** The production emitter owner and its existing scripted connectors.
//! - **Must not know.** Metric storage or external driver implementations.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests own metric witnesses")
)]

use nervix_connector::EmitterRecordAcknowledgements;

use super::*;

fn encoded_connector(
    script: impl Into<nervix_connector_fake::PublishScript>,
) -> EmitterConnectorState {
    encoded_driver(nervix_connector_fake::FakeEmitter::new(script))
}

fn encoded_driver(
    driver: nervix_connector_fake::FakeEmitter<nervix_connector_fake::Records>,
) -> EmitterConnectorState {
    let schema = crate::runtime::test_fixtures::EntrypointTestDomain {
        relays: &[],
        fields: &[("value", ParseAsType::I64)],
        branch_fields: &[],
    };
    EmitterConnectorState::opened(Box::new(
        crate::runtime::emitter_encoding::EncodedRecordEmitter {
            connector: Box::new(driver),
            codec: schema.codec(),
            batch: None,
        },
    ))
}

struct EmitterWaitingToAbandon {
    staged: Option<(u64, AckSet)>,
}

#[async_trait::async_trait]
impl EmitterLifecycle for EmitterWaitingToAbandon {
    fn kind(&self) -> nervix_models::EmitterEntityKind {
        nervix_models::EmitterEntityKind::Iceberg(nervix_models::IcebergEmitterEntity::Table)
    }

    async fn finish(&mut self, _deadline: Instant) -> EmitterFinishResult {
        assert!(
            self.staged.is_none(),
            "the host finishes after releasing staged rows"
        );
        Ok(EmitterFinish::NothingHeld)
    }

    fn staged_messages(&self) -> u64 {
        self.staged.as_ref().map_or(0, |(rows, _)| *rows)
    }

    fn release_staged_as_done(&mut self) -> u64 {
        self.staged.take().map_or(0, |(rows, acks)| {
            acks.ack_success();
            rows
        })
    }

    async fn abandon_staged(&mut self) -> Option<EmitterRecordAcknowledgements> {
        std::future::pending().await
    }
}

#[async_trait::async_trait]
impl EmitterConnector for EmitterWaitingToAbandon {
    fn lifecycle(&self) -> &dyn EmitterLifecycle {
        self
    }

    fn lifecycle_mut(&mut self) -> &mut dyn EmitterLifecycle {
        self
    }

    async fn publish_batches(
        &mut self,
        _context: &EmitterConnectorContext,
        _publication: EmitterPublication<'_>,
    ) -> EmitterRuntimeResult<()> {
        Ok(())
    }
}

/// A drop ends the task's direct give-up wait and lets the connector account for rows still staged.
#[nervix_primitives::test(start_paused = true)]
async fn a_drop_interrupts_staged_cleanup_and_the_connector_releases_the_rows() {
    use std::task::Poll;

    let (acks, completion) = AckSet::root();
    let mut connector = EmitterConnectorState::opened(Box::new(EmitterWaitingToAbandon {
        staged: Some((3, acks)),
    }));
    let EmitterConnectorState::Open(open) = &mut connector else {
        panic!("the staged connector is open");
    };
    open.staged_give_up = GiveUpClock::RanOut;
    let requested = CancellationToken::new();
    let node_drop = NodeDrop::new(
        requested.clone(),
        nervix_models::DiscardedWorkKind::UndeliveredRecords,
    );
    let mut give_up = EmitterGiveUp::new(Some(Duration::ZERO));
    let mut buffer = EmitterBatchBuffer::default();

    {
        let mut cleanup = std::pin::pin!(connector.give_up_staged_until_drop(
            &mut give_up,
            &mut buffer,
            &node_drop
        ));
        let first =
            std::future::poll_fn(|context| Poll::Ready(cleanup.as_mut().poll(context))).await;
        assert!(
            first.is_pending(),
            "the connector is still cleaning up its rows"
        );
        requested.cancel();
        let outcome = nervix_primitives::time::timeout(Duration::from_secs(10), cleanup)
            .await
            .assured("drop ends the cleanup wait");
        assert_eq!(outcome, None);
    }

    assert_eq!(connector.release_staged_as_done(), 3);
    assert_eq!(connector.release_staged_as_done(), 0);
    assert_eq!(give_up.release_as_done(), 0);
    assert_eq!(completion.wait().await, crate::runtime_ack::AckOutcome::Ack);
}

#[nervix_primitives::test]
async fn a_stop_drain_recovers_the_same_instance_and_finishes_before_close() {
    use nervix_connector::{EmitterConnector as _, ParsedRetryPolicy};
    use nervix_connector_fake::{
        EmitterLifecycleOperation as Op, FakeEmitter, PublishAnswer, Records,
    };

    let context = emitter_context();
    let plan = FakeEmitter::<Records>::new([PublishAnswer::Fail, PublishAnswer::ConfirmAll]);
    let observations = plan.observations();
    let driver = FakeEmitter::open(plan, context.emitter_host())
        .await
        .assured("fixture opens");
    let schema = crate::runtime::test_fixtures::EntrypointTestDomain {
        relays: &[],
        fields: &[("value", ParseAsType::I64)],
        branch_fields: &[],
    };
    let mut connector = EmitterConnectorState::opened(Box::new(
        crate::runtime::emitter_encoding::EncodedRecordEmitter {
            connector: Box::new(driver),
            codec: schema.codec(),
            batch: None,
        },
    ));
    let mut buffer = measured_buffer(&context);
    buffer
        .push(
            &context,
            EmitterPublishBatch::from_batch(input_batch(), Timestamp::from_unix_nanos(100)),
        )
        .assured("the fixture batch is buffered");
    let faults = ConfiguredFaultInjection::default();
    let mut backoff = RuntimeReconnectBackoff::from_policy(
        ParsedRetryPolicy {
            backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(2),
        },
        nervix_connector::RetryBackoffSettings::default(),
    );
    let (_shutdown, mut shutdown_rx) = watch::channel(false);
    let (_stop, mut stop_rx) = watch::channel(None);
    let mut give_up = EmitterGiveUp::new(None);
    let mut control = EmitterPublishControl {
        fault_injection: &faults,
        shutdown_rx: &mut shutdown_rx,
        stop_rx: &mut stop_rx,
        backoff: &mut backoff,
        give_up: &mut give_up,
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let drained = connector
        .drain_for_stop(
            "scripted",
            &context,
            &mut control,
            &mut buffer,
            deadline,
            EmitterPublishAttemptKind::Initial,
        )
        .await;
    let EmitterStopDrainOutcome::Finished { report, .. } = drained else {
        panic!("the retained emitter must recover and drain by its original stop deadline");
    };
    assert_eq!(report.map(|report| report.messages), Some(1));
    assert!(buffer.is_empty());
    connector.close_transport(&context).await;
    let observed = observations.lock();
    assert_eq!(
        observed.lifecycle,
        [Op::Open, Op::Suspend, Op::Resume, Op::Finish, Op::Close]
    );
    assert_eq!(observed.finishes, [deadline]);
    assert_eq!(observed.payloads().len(), 2);
    assert_eq!(observed.payloads()[0], observed.payloads()[1]);
    let metrics = DestinationProbe { context: &context };
    metrics.event("nervix_emitter_retries_total", &[("cause", "publish")], 1.0);
    metrics.event("nervix_emitter_retry_wait_seconds_total", &[], 0.001);
    metrics.event("nervix_emitter_records_retried_total", &[], 1.0);
    metrics.event(
        "nervix_emitter_opens_total",
        &[("outcome", "succeeded")],
        1.0,
    );
    metrics.event(
        "nervix_emitter_finishes_total",
        &[("outcome", "nothing_held")],
        1.0,
    );
}

struct DestinationProbe<'a> {
    context: &'a EmitterConnectorContext,
}

fn measured_buffer(context: &EmitterConnectorContext) -> EmitterBatchBuffer {
    let mut buffer = EmitterBatchBuffer::new(
        context,
        &FlushPolicy::Immediate,
        Arc::new(EmitterBufferedMessages::default()),
    );
    buffer.set_flush_policy(RuntimeFlushPolicy::Each {
        interval: Duration::from_secs(60),
        max_batch_size: 1,
    });
    buffer
}

impl DestinationProbe<'_> {
    fn event(&self, family: &str, labels: &[(&str, &str)], expected: f64) {
        let text = self.context.runtime.inner.metrics.prometheus_text();
        let prefix = if family.ends_with('{') {
            family.to_owned()
        } else {
            format!("{family}{{")
        };
        let emitter = format!("emitter=\"{}\"", self.context.emitter);
        let mut sample = None;
        for line in text.lines() {
            if !line.starts_with(&prefix) || !line.contains(&emitter) {
                continue;
            }
            let matches = labels
                .iter()
                .all(|(key, value)| line.contains(&format!("{key}=\"{value}\"")));
            if !matches {
                continue;
            }
            let (_, value) = line
                .rsplit_once(' ')
                .assured("samples end in numeric values");
            sample = Some(
                value
                    .parse::<f64>()
                    .assured("the maintained encoder emits numbers"),
            );
            break;
        }
        assert_eq!(
            sample,
            Some(expected),
            "missing or wrong {family} with {labels:?} in {text}"
        );
    }

    fn payload_sample(&self, family: &str, state: Option<&str>, expected: f64) {
        if let Some(state) = state {
            self.event(family, &[("state", state)], expected);
        } else {
            self.event(family, &[], expected);
        }
    }

    fn assert_sample(&self, family: &str, operation: &str, outcome: Option<&str>, expected: f64) {
        let mut labels = vec![("operation", operation)];
        if let Some(outcome) = outcome {
            labels.push(("outcome", outcome));
        }
        self.event(family, &labels, expected);
    }

    fn attempts(&self, operation: &str, outcome: &str, expected: f64) {
        self.assert_sample(
            "nervix_emitter_publish_attempts_total{",
            operation,
            Some(outcome),
            expected,
        );
    }

    fn durations(&self, operation: &str, expected: f64) {
        self.assert_sample(
            "nervix_emitter_publish_duration_seconds_count{",
            operation,
            None,
            expected,
        );
    }
}

#[test]
fn destination_handles_register_every_attempt_child_before_work() {
    let context = emitter_context();
    let metrics = DestinationProbe { context: &context };
    for operation in ["publish", "commit"] {
        for outcome in ["succeeded", "transient", "misconfigured", "violation"] {
            metrics.attempts(operation, outcome, 0.0);
        }
        metrics.durations(operation, 0.0);
    }
}

#[nervix_primitives::test]
async fn an_empty_flush_is_not_a_destination_attempt() {
    let context = emitter_context();
    let faults = ConfiguredFaultInjection::default();
    let mut backoff = RuntimeReconnectBackoff::default();
    let (_shutdown, mut shutdown_rx) = watch::channel(false);
    let (_stop, mut stop_rx) = watch::channel(None);
    let mut give_up = EmitterGiveUp::new(None);
    let mut control = EmitterPublishControl {
        fault_injection: &faults,
        shutdown_rx: &mut shutdown_rx,
        stop_rx: &mut stop_rx,
        backoff: &mut backoff,
        give_up: &mut give_up,
    };
    let mut connector = EmitterConnectorState::opened(Box::new(unencodable_emitter()));
    let mut buffer = releasing_buffer();
    assert!(
        connector
            .flush_buffer(
                &context,
                &mut control,
                &mut buffer,
                EmitterPublishAttemptKind::Initial
            )
            .await
            .assured("an empty flush performs no encoding")
            .is_none()
    );
    DestinationProbe { context: &context }.durations("publish", 0.0);
}

#[nervix_primitives::test]
async fn a_failed_preparation_counts_once_and_retains_its_unresolved_batch() {
    let context = emitter_context();
    let faults = ConfiguredFaultInjection::default();
    let mut backoff = RuntimeReconnectBackoff::default();
    let (_shutdown, mut shutdown_rx) = watch::channel(false);
    let (_stop, mut stop_rx) = watch::channel(None);
    let mut give_up = EmitterGiveUp::new(None);
    let mut control = EmitterPublishControl {
        fault_injection: &faults,
        shutdown_rx: &mut shutdown_rx,
        stop_rx: &mut stop_rx,
        backoff: &mut backoff,
        give_up: &mut give_up,
    };
    let mut connector = EmitterConnectorState::opened(Box::new(unencodable_emitter()));
    let mut buffer = releasing_buffer();
    let batch = EmitterPublishBatch::from_batch(input_batch(), Timestamp::from_unix_nanos(100));
    let failure = match connector
        .publish_batch(&context, &mut control, &mut buffer, batch)
        .await
    {
        Ok(_) => panic!("the fixture's codec cannot encode its input schema"),
        Err(failure) => failure,
    };
    assert_eq!(
        *failure.error().current_context(),
        EmitterRuntimeError::EncodeBatch
    );
    assert_eq!(buffer.pending().len(), 1);
    let metrics = DestinationProbe { context: &context };
    metrics.attempts("publish", "violation", 1.0);
    metrics.attempts("publish", "transient", 0.0);
    metrics.durations("publish", 1.0);
    metrics.durations("commit", 0.0);
}

#[nervix_primitives::test]
async fn a_staged_write_and_its_commit_are_separate_destination_attempts() {
    let context = emitter_context();
    let faults = ConfiguredFaultInjection::default();
    let mut backoff = RuntimeReconnectBackoff::default();
    let (_shutdown, mut shutdown_rx) = watch::channel(false);
    let (_stop, mut stop_rx) = watch::channel(None);
    let mut give_up = EmitterGiveUp::new(None);
    let mut control = EmitterPublishControl {
        fault_injection: &faults,
        shutdown_rx: &mut shutdown_rx,
        stop_rx: &mut stop_rx,
        backoff: &mut backoff,
        give_up: &mut give_up,
    };
    let mut connector = EmitterConnectorState::opened(Box::new(staging_emitter(
        Duration::from_secs(60),
        u64::MAX,
        None,
    )));
    let mut buffer = measured_buffer(&context);
    let batch = EmitterPublishBatch::from_batch(input_batch(), Timestamp::from_unix_nanos(100));
    assert!(
        publish(&mut connector, &context, &mut control, &mut buffer, batch)
            .await
            .is_none()
    );
    let metrics = DestinationProbe { context: &context };
    metrics.attempts("publish", "succeeded", 1.0);
    metrics.durations("publish", 1.0);
    metrics.durations("commit", 0.0);

    metrics.payload_sample("nervix_emitter_work_messages", Some("staged"), 1.0);

    let committed = connector
        .commit_staged_once(
            &context,
            &mut control,
            &mut buffer,
            EmitterCommitReason::Drain,
        )
        .await
        .assured("the scripted staged rows commit successfully");
    assert_eq!(committed.map(|report| report.messages), Some(1));
    metrics.payload_sample("nervix_emitter_work_messages", Some("staged"), 0.0);
    metrics.payload_sample("nervix_emitter_work_messages", Some("in_flight"), 0.0);
    metrics.attempts("commit", "succeeded", 1.0);
    metrics.durations("commit", 1.0);
    assert!(
        connector
            .commit_staged_once(
                &context,
                &mut control,
                &mut buffer,
                EmitterCommitReason::Drain
            )
            .await
            .assured("a commit with nothing staged is idle")
            .is_none()
    );
    metrics.durations("commit", 1.0);
}

#[nervix_primitives::test]
async fn a_failed_commit_retains_staged_rows_and_counts_its_successful_retry_separately() {
    let context = emitter_context();
    let faults = ConfiguredFaultInjection::default();
    let mut backoff = RuntimeReconnectBackoff::default();
    let (_shutdown, mut shutdown_rx) = watch::channel(false);
    let (_stop, mut stop_rx) = watch::channel(None);
    let mut give_up = EmitterGiveUp::new(None);
    let mut control = EmitterPublishControl {
        fault_injection: &faults,
        shutdown_rx: &mut shutdown_rx,
        stop_rx: &mut stop_rx,
        backoff: &mut backoff,
        give_up: &mut give_up,
    };
    let mut connector = EmitterConnectorState::opened(Box::new(staging_emitter(
        Duration::from_secs(60),
        u64::MAX,
        Some(EmitterWriteError::Commit {
            connector: "scripted",
        }),
    )));
    let mut buffer = measured_buffer(&context);
    let batch = EmitterPublishBatch::from_batch(input_batch(), Timestamp::from_unix_nanos(100));
    assert!(
        publish(&mut connector, &context, &mut control, &mut buffer, batch)
            .await
            .is_none()
    );
    let failure = match connector
        .commit_staged_once(
            &context,
            &mut control,
            &mut buffer,
            EmitterCommitReason::Drain,
        )
        .await
    {
        Ok(_) => panic!("the scripted commit must report its transient failure"),
        Err(failure) => failure,
    };
    assert!(failure.current_context().is_retryable_publish_failure());
    assert_eq!(connector.staged_messages(), 1);
    let metrics = DestinationProbe { context: &context };
    metrics.attempts("commit", "transient", 1.0);
    metrics.payload_sample("nervix_emitter_work_messages", Some("staged"), 1.0);
    metrics.payload_sample("nervix_emitter_work_messages", Some("in_flight"), 0.0);
    metrics.attempts("commit", "succeeded", 0.0);
    metrics.durations("commit", 1.0);
    let wait = control.backoff.next_delay();
    let acknowledgements = connector.pending_acks(&buffer);
    let backoff_end = EmitterConnectorState::wait_for_commit_retry(
        "scripted",
        &context,
        &mut control,
        &acknowledgements,
        &failure,
        None,
    )
    .await
    .assured("the declared commit delay completes");
    assert_eq!(backoff_end, InlineBackoffEnd::Due);
    metrics.event("nervix_emitter_retries_total", &[("cause", "commit")], 1.0);
    metrics.event(
        "nervix_emitter_retry_wait_seconds_total",
        &[],
        wait.as_secs_f64(),
    );
    metrics.event("nervix_emitter_records_retried_total", &[], 0.0);
    let committed = connector
        .commit_staged_once(
            &context,
            &mut control,
            &mut buffer,
            EmitterCommitReason::Drain,
        )
        .await
        .assured("retry commits the retained staged row");
    assert_eq!(committed.map(|report| report.messages), Some(1));
    assert_eq!(connector.staged_messages(), 0);
    metrics.payload_sample("nervix_emitter_work_messages", Some("staged"), 0.0);
    metrics.attempts("commit", "transient", 1.0);
    metrics.attempts("commit", "succeeded", 1.0);
    metrics.durations("commit", 2.0);
    metrics.attempts("publish", "succeeded", 1.0);
}

#[nervix_primitives::test]
async fn unanswered_records_are_transient_and_their_retry_counts_one_success() {
    use nervix_connector_fake::{MemberAnswer, PublishAnswer};
    let context = emitter_context();
    let faults = ConfiguredFaultInjection::default();
    let mut backoff = RuntimeReconnectBackoff::default();
    let (_shutdown, mut shutdown_rx) = watch::channel(false);
    let (_stop, mut stop_rx) = watch::channel(None);
    let mut give_up = EmitterGiveUp::new(None);
    let mut control = EmitterPublishControl {
        fault_injection: &faults,
        shutdown_rx: &mut shutdown_rx,
        stop_rx: &mut stop_rx,
        backoff: &mut backoff,
        give_up: &mut give_up,
    };
    let mut connector = encoded_connector([
        PublishAnswer::Members(vec![MemberAnswer::Unanswered]),
        PublishAnswer::ConfirmAll,
    ]);
    let mut buffer = measured_buffer(&context);
    let batch = EmitterPublishBatch::from_batch(input_batch(), Timestamp::from_unix_nanos(100));
    let failure = match connector
        .publish_batch(&context, &mut control, &mut buffer, batch)
        .await
    {
        Ok(_) => panic!("the fake left its one record unanswered"),
        Err(failure) => failure,
    };
    assert!(matches!(
        failure.error().current_context(),
        EmitterRuntimeError::UnansweredEmitterRecords {
            unanswered: 1,
            records: 1
        }
    ));
    assert!(
        failure
            .error()
            .current_context()
            .is_retryable_publish_failure()
    );
    assert_eq!(buffer.pending().len(), 1);
    let metrics = DestinationProbe { context: &context };
    metrics.attempts("publish", "transient", 1.0);
    metrics.attempts("publish", "violation", 0.0);
    metrics.durations("publish", 1.0);
    metrics.payload_sample("nervix_emitter_payloads_total", None, 1.0);
    metrics.payload_sample("nervix_emitter_payload_source_messages_total", None, 1.0);
    metrics.payload_sample("nervix_emitter_payload_encoded_bytes_total", None, 11.0);
    metrics.payload_sample("nervix_emitter_work_messages", Some("prepared"), 1.0);
    metrics.payload_sample("nervix_emitter_work_messages", Some("in_flight"), 0.0);
    let published = connector
        .flush_buffer(
            &context,
            &mut control,
            &mut buffer,
            EmitterPublishAttemptKind::Retry,
        )
        .await
        .assured("the scripted retry confirms its retained record");
    assert_eq!(published.map(|report| report.messages), Some(1));
    assert!(buffer.is_empty());
    metrics.attempts("publish", "succeeded", 1.0);
    metrics.attempts("publish", "transient", 1.0);
    metrics.durations("publish", 2.0);
    metrics.payload_sample("nervix_emitter_payloads_total", None, 1.0);
    metrics.payload_sample("nervix_emitter_payload_source_messages_total", None, 1.0);
    metrics.payload_sample("nervix_emitter_payload_encoded_bytes_total", None, 11.0);
    metrics.payload_sample("nervix_emitter_work_messages", Some("buffered"), 0.0);
    metrics.payload_sample("nervix_emitter_work_messages", Some("prepared"), 0.0);
    metrics.payload_sample("nervix_emitter_work_messages", Some("in_flight"), 0.0);
}

#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn an_unknown_record_is_a_violation_without_accepting_a_foreign_answer() {
    let context = emitter_context();
    context
        .runtime
        .inner
        .fault_injection
        .answer_next_emitter_with_unknown_record(context.emitter.as_str());
    let faults = ConfiguredFaultInjection::default();
    let mut backoff = RuntimeReconnectBackoff::default();
    let (_shutdown, mut shutdown_rx) = watch::channel(false);
    let (_stop, mut stop_rx) = watch::channel(None);
    let mut give_up = EmitterGiveUp::new(None);
    let mut control = EmitterPublishControl {
        fault_injection: &faults,
        shutdown_rx: &mut shutdown_rx,
        stop_rx: &mut stop_rx,
        backoff: &mut backoff,
        give_up: &mut give_up,
    };
    let mut connector = encoded_connector([nervix_connector_fake::PublishAnswer::ConfirmAll]);
    let mut buffer = releasing_buffer();
    let batch = EmitterPublishBatch::from_batch(input_batch(), Timestamp::from_unix_nanos(100));
    let failure = match connector
        .publish_batch(&context, &mut control, &mut buffer, batch)
        .await
    {
        Ok(_) => panic!("the host must refuse an answer for a record outside its write"),
        Err(failure) => failure,
    };
    assert_eq!(
        *failure.error().current_context(),
        EmitterRuntimeError::UnknownEmitterRecord {
            record: 1,
            records: 1
        }
    );
    assert!(
        !failure
            .error()
            .current_context()
            .is_retryable_publish_failure()
    );
    assert_eq!(buffer.pending().len(), 1);
    let metrics = DestinationProbe { context: &context };
    metrics.attempts("publish", "violation", 1.0);
    metrics.attempts("publish", "succeeded", 0.0);
    metrics.durations("publish", 1.0);
}

mod outcomes;
