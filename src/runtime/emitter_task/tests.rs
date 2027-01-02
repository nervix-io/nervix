//! Emitter task lifecycle evidence.
//!
//! Layer: harness.
//! - **Owns.** Existing task, buffering, retry and terminal finish regression tests.
//! - **Depends on.** The production emitter task and shared runtime fixtures.
//! - **Must not know.** External connector drivers or independently reconstructed task policy.

use nervix_connector::{EmitterFinishResult, EmitterLifecycle, EmitterRecordAcknowledgements};

use super::*;
use crate::runtime::{
    events::RuntimeErrorEvent,
    test_fixtures::{
        commit_remote_ack_alive_interval, emitter_context, input_batch, input_batch_with,
        input_schema,
    },
};

fn task_state(context: &EmitterConnectorContext) -> EmitterTaskState {
    let mut buffer = EmitterBatchBuffer::default();
    buffer.set_flush_policy(RuntimeFlushPolicy::Immediate {
        minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
    });
    EmitterTaskState::new(
        EmitterConnectorState::Unavailable {
            external_code: None,
            retry_open: None,
            reason: "test emitter is unavailable".to_string(),
        },
        buffer,
        RuntimeReconnectBackoff::default(),
        EmitterGiveUp::new(None),
        context,
    )
}

fn output_metrics(context: &EmitterConnectorContext) -> EmitterOutputMetrics {
    EmitterOutputMetrics::WithoutRelay(
        context
            .runtime
            .inner
            .metrics
            .resolve_global_node_message_metrics(
                &context.domain,
                ModelKind::Emitter,
                &ModelName::from(&context.emitter),
                None,
                "sent",
            ),
    )
}

fn batch_context<'a>(
    context: &'a EmitterConnectorContext,
    routing: &'a mut DomainRoutingCache,
    output_metrics: &'a EmitterOutputMetrics,
    node: &'a ModelName,
    source_filters: &'a HashMap<RelayName, CompiledProgramWithMaterializedInterest>,
    materialized_state: &'a [nervix_models::MaterializedStateDependency],
) -> EmitterBatchContext<'a> {
    EmitterBatchContext {
        error_routing: &context.routing,
        metrics_dirty: &context.metrics_dirty,
        cut_report: &context.cut_report,
        runtime: &context.runtime,
        executor: &context.executor,
        routing,
        domain_clock: &context.clock,
        domain: &context.domain,
        emitter: &context.emitter,
        node,
        output_metrics,
        interactions: &context.interactions,
        error_arms_read_rows: false,
        source_filters,
        filter_map: None,
        ordering_group: None,
        envelope: None,
        without_body: false,
        materialized_state,
        remote_ack_timing: &context.remote_ack_timing,
        in_hand: 0,
        node_drop: NodeDrop::new(
            CancellationToken::new(),
            DiscardedWorkKind::UndeliveredRecords,
        ),
    }
}

/// An emitter that dials by name takes the resolver from its host handle when it opens. On a node
/// without one the open fails as the emitter's initialization, which the host retries, and the
/// emitter shows the reason the missing resolver names.
#[test]
fn emitter_handle_reports_missing_node_dns_as_initialization_failure() {
    let context = emitter_context();
    let refused = context
        .emitter_host()
        .dns()
        .err()
        .assured("the fixture runtime has no DNS resolver");
    assert_eq!(
        *refused.current_context(),
        nervix_connector::HostServiceError::DnsNotInstalled
    );

    // As a connector that could not open reports it, and its composition root after it.
    let error = refused
        .change_context(nervix_connector::EmitterOpenError::Initialize { connector: "kafka" })
        .change_context(EmitterRuntimeError::InitializeConnector);
    assert!(matches!(
        error.current_context(),
        EmitterRuntimeError::InitializeConnector
    ));
    assert_eq!(
        emitter_error_message(&error),
        "the node DNS resolver is not installed"
    );
}

/// A pooled emitter whose client cannot open shows the client that could not open, unless
/// something beneath describes the failure in its own words.
#[test]
fn an_emitter_names_the_client_it_could_not_lease_unless_a_cause_describes_itself() {
    let unopened = || {
        Report::new(nervix_connector::EmitterOpenError::Initialize {
            connector: "postgres",
        })
        .change_context(SharedClientError::Open {
            client: "database".to_string(),
        })
    };

    let bare = unopened().change_context(EmitterRuntimeError::InitializeConnector);
    assert_eq!(
        emitter_error_message(&bare),
        "failed to open client 'database'"
    );

    let described = unopened()
        .attach_printable("connection refused")
        .change_context(EmitterRuntimeError::InitializeConnector);
    assert_eq!(emitter_error_message(&described), "connection refused");

    let unrelated = Report::new(EmitterRuntimeError::InitializeConnector);
    assert_eq!(
        emitter_error_message(&unrelated),
        "failed to initialize emitter connector"
    );
}

/// An emitter names the entity its destination is, with what refused or interrupted its lookup, ahead
/// of any other description of the same failure.
#[test]
fn an_emitter_names_the_entity_its_lookup_failed_for_and_what_failed_it() {
    use nervix_connector::{EntityVerificationError, HostServiceError, MissingExternalEntity};

    let resuming = |verification: EntityVerificationError| {
        Report::new(HostServiceError::DnsNotInstalled)
            .change_context(verification)
            .attach_printable("the connector's own description")
            .change_context(nervix_connector::EmitterLifecycleError::Resume { connector: "kafka" })
            .change_context(EmitterRuntimeError::ResumeConnector)
    };
    let missing = || MissingExternalEntity {
        kind: "topic",
        name: "orders".to_string(),
    };
    let MissingExternalEntity { kind, name } = missing();
    for (verification, described) in [
        (
            EntityVerificationError::Missing(missing()),
            "topic 'orders' does not exist",
        ),
        (
            EntityVerificationError::Refused {
                kind,
                name: name.clone(),
            },
            "access to topic 'orders' was refused: the node DNS resolver is not installed",
        ),
        (
            EntityVerificationError::Unavailable { kind, name },
            "could not verify topic 'orders': the node DNS resolver is not installed",
        ),
    ] {
        assert_eq!(emitter_error_message(&resuming(verification)), described);
    }

    let write = Report::new(missing())
        .change_context(nervix_connector::EmitterWriteError::Misconfigured { connector: "kafka" })
        .attach_printable("the connector's own description")
        .change_context(EmitterRuntimeError::ResumeConnector);
    assert_eq!(
        emitter_error_message(&write),
        "topic 'orders' does not exist"
    );
}

/// An emitter whose client names a TLS file the node cannot read shows that file with the reason,
/// unless its connector describes the failure in its own words.
#[test]
fn an_emitter_names_the_tls_file_its_client_cannot_read_unless_its_connector_describes_it() {
    let directory = tempfile::tempdir().assured("a temporary directory can be created");
    let missing = directory.path().join("missing.pem");
    let unread = || {
        nervix_connector::read_tls_file(&missing, "TLS CA certificate")
            .expect_err("nothing was written to the fixture's path")
            .change_context(nervix_connector::EmitterOpenError::InvalidConfiguration {
                connector: "HTTP",
            })
    };

    let bare = unread().change_context(EmitterRuntimeError::InitializeConnector);
    assert_eq!(
        emitter_error_message(&bare),
        format!(
            "failed to read TLS CA certificate '{}': No such file or directory (os error 2)",
            missing.display()
        )
    );

    let described = unread()
        .attach_printable("the connector's own description")
        .change_context(EmitterRuntimeError::InitializeConnector);
    assert_eq!(
        emitter_error_message(&described),
        "the connector's own description"
    );
}

/// An emitter whose client names a damaged TLS file shows that file with its damage.
#[test]
fn an_emitter_names_the_damaged_tls_file_of_its_client() {
    let directory = tempfile::tempdir().assured("a temporary directory can be created");
    let key = directory.path().join("client.key");
    std::fs::write(
        &key,
        "-----BEGIN PRIVATE KEY-----MadeUp-----END PRIVATE KEY-----",
    )
    .assured("the fixture is writable");
    let damaged = nervix_connector::TlsFile::read(key.clone(), "TLS private key")
        .assured("the fixture was just written")
        .required_private_key()
        .expect_err("a key on one line is a section without an end")
        .change_context(nervix_connector::EmitterOpenError::InvalidConfiguration {
            connector: "HTTP",
        })
        .change_context(EmitterRuntimeError::InitializeConnector);
    assert_eq!(
        emitter_error_message(&damaged),
        format!(
            "TLS private key '{}' has a PEM section without an end",
            key.display()
        )
    );
}

#[test]
fn emitter_error_classification_is_explicit_for_every_context() {
    for retryable in [
        EmitterRuntimeError::ConnectorNotInitialized,
        EmitterRuntimeError::ResumeConnector,
        EmitterRuntimeError::ConnectorWaiting,
        EmitterRuntimeError::PublishBatch,
        EmitterRuntimeError::PublishStalled,
        EmitterRuntimeError::DestinationMisconfigured,
        EmitterRuntimeError::UnansweredEmitterRecords {
            unanswered: 1,
            records: 2,
        },
    ] {
        assert!(retryable.is_retryable_publish_failure());
        assert!(emitter_publish_error_is_retryable(&Report::new(retryable)));
    }
    for terminal in [
        EmitterRuntimeError::InvalidConnectorConfig,
        EmitterRuntimeError::CommitGivenUp,
        EmitterRuntimeError::InitializeConnector,
        EmitterRuntimeError::CloseConnector,
        EmitterRuntimeError::FlushPolicyNotInitialized,
        EmitterRuntimeError::FaultInjected,
        EmitterRuntimeError::EncodeBatch,
        EmitterRuntimeError::PreparedRowOutOfBounds {
            row: 1,
            row_count: 1,
        },
        EmitterRuntimeError::RowAlreadyPrepared { row: 0 },
        EmitterRuntimeError::UnknownEmitterRecord {
            record: 2,
            records: 2,
        },
        EmitterRuntimeError::EmitterRecordAnsweredTwice { record: 0 },
    ] {
        assert!(!terminal.is_retryable_publish_failure());
        assert!(!emitter_publish_error_is_retryable(&Report::new(terminal)));
    }

    let failure = |error: EmitterRuntimeError, codec_route: bool| {
        EmitterBatchFailure::of(&Report::new(error), codec_route)
    };
    assert_eq!(
        failure(EmitterRuntimeError::EncodeBatch, true),
        EmitterBatchFailure {
            class: MessageErrorClass::CODEC,
            operation: MessageErrorOperation::Encode,
        }
    );
    assert_eq!(
        failure(EmitterRuntimeError::EncodeBatch, false),
        EmitterBatchFailure {
            class: MessageErrorClass::CODEC,
            operation: MessageErrorOperation::Values,
        }
    );
    assert_eq!(
        failure(EmitterRuntimeError::PublishBatch, true),
        EmitterBatchFailure::REFUSED
    );
    assert_eq!(
        failure(EmitterRuntimeError::FaultInjected, false),
        EmitterBatchFailure::REFUSED
    );
    for cut in [
        EmitterRuntimeError::StopDeadlineElapsed,
        EmitterRuntimeError::ShutdownWhileStalled,
    ] {
        assert_eq!(
            failure(cut, true),
            EmitterBatchFailure {
                class: MessageErrorClass::INTERRUPTED,
                operation: MessageErrorOperation::Publish,
            }
        );
    }
    assert_eq!(
        failure(
            EmitterRuntimeError::SourceFilter {
                relay: "orders".parse().expect("a valid relay name"),
            },
            false
        ),
        EmitterBatchFailure {
            class: MessageErrorClass::EVALUATION,
            operation: MessageErrorOperation::Publish,
        }
    );
    assert_eq!(
        failure(EmitterRuntimeError::BuildPublishBatch, true),
        EmitterBatchFailure {
            class: MessageErrorClass::INTERNAL,
            operation: MessageErrorOperation::Publish,
        }
    );
}

/// Every failure that can end a publish batch names the class each of its rows carries: the
/// destination or connector refusing for good, Nervix cutting the work at a deadline, the codec,
/// a source filter, or a broken invariant of the emitter's own bookkeeping.
#[test]
fn every_emitter_failure_names_the_class_of_the_rows_it_ends() {
    let relay: RelayName = "orders".parse().expect("a valid relay name");
    let classified = [
        (
            EmitterRuntimeError::ConnectorNotInitialized,
            MessageErrorClass::REFUSED,
        ),
        (
            EmitterRuntimeError::ResumeConnector,
            MessageErrorClass::REFUSED,
        ),
        (
            EmitterRuntimeError::ConnectorWaiting,
            MessageErrorClass::REFUSED,
        ),
        (
            EmitterRuntimeError::PublishBatch,
            MessageErrorClass::REFUSED,
        ),
        (
            EmitterRuntimeError::PublishStalled,
            MessageErrorClass::REFUSED,
        ),
        (
            EmitterRuntimeError::InvalidConnectorConfig,
            MessageErrorClass::REFUSED,
        ),
        (
            EmitterRuntimeError::DestinationMisconfigured,
            MessageErrorClass::REFUSED,
        ),
        (
            EmitterRuntimeError::CommitGivenUp,
            MessageErrorClass::UNAVAILABLE,
        ),
        (
            EmitterRuntimeError::InitializeConnector,
            MessageErrorClass::REFUSED,
        ),
        (
            EmitterRuntimeError::CloseConnector,
            MessageErrorClass::REFUSED,
        ),
        (
            EmitterRuntimeError::FaultInjected,
            MessageErrorClass::REFUSED,
        ),
        (EmitterRuntimeError::FinalFlush, MessageErrorClass::REFUSED),
        (
            EmitterRuntimeError::FinishTransport,
            MessageErrorClass::REFUSED,
        ),
        (
            EmitterRuntimeError::ShutdownWhileStalled,
            MessageErrorClass::INTERRUPTED,
        ),
        (
            EmitterRuntimeError::StopDeadlineElapsed,
            MessageErrorClass::INTERRUPTED,
        ),
        (EmitterRuntimeError::EncodeBatch, MessageErrorClass::CODEC),
        (
            EmitterRuntimeError::SourceFilter { relay },
            MessageErrorClass::EVALUATION,
        ),
        (
            EmitterRuntimeError::EncodingRefused,
            MessageErrorClass::INTERNAL,
        ),
        (
            EmitterRuntimeError::UnansweredEmitterRecords {
                unanswered: 1,
                records: 2,
            },
            MessageErrorClass::INTERNAL,
        ),
        (
            EmitterRuntimeError::FlushPolicyNotInitialized,
            MessageErrorClass::INTERNAL,
        ),
        (
            EmitterRuntimeError::HeaderCountMismatch {
                header_count: 1,
                row_count: 2,
            },
            MessageErrorClass::INTERNAL,
        ),
        (
            EmitterRuntimeError::OrderingGroupCountMismatch {
                group_count: 1,
                row_count: 2,
            },
            MessageErrorClass::INTERNAL,
        ),
        (
            EmitterRuntimeError::OrderingGroupRowOutOfBounds {
                row: 2,
                row_count: 2,
            },
            MessageErrorClass::INTERNAL,
        ),
        (
            EmitterRuntimeError::SelectOrderingGroups,
            MessageErrorClass::INTERNAL,
        ),
        (
            EmitterRuntimeError::DeliveryRowOutOfBounds {
                row: 2,
                row_count: 2,
            },
            MessageErrorClass::INTERNAL,
        ),
        (
            EmitterRuntimeError::AcknowledgementRowOutOfBounds {
                row: 2,
                row_count: 2,
            },
            MessageErrorClass::INTERNAL,
        ),
        (
            EmitterRuntimeError::RejectionRowOutOfBounds {
                row: 2,
                row_count: 2,
            },
            MessageErrorClass::INTERNAL,
        ),
        (
            EmitterRuntimeError::PreparedRowOutOfBounds {
                row: 2,
                row_count: 2,
            },
            MessageErrorClass::INTERNAL,
        ),
        (
            EmitterRuntimeError::RowAlreadyPrepared { row: 0 },
            MessageErrorClass::INTERNAL,
        ),
        (
            EmitterRuntimeError::UnknownEmitterRecord {
                record: 2,
                records: 2,
            },
            MessageErrorClass::INTERNAL,
        ),
        (
            EmitterRuntimeError::EmitterRecordAnsweredTwice { record: 0 },
            MessageErrorClass::INTERNAL,
        ),
        (
            EmitterRuntimeError::RowPreparation {
                batch_index: 0,
                violation: RowPreparationViolation::EmptyRequest,
            },
            MessageErrorClass::INTERNAL,
        ),
        (
            EmitterRuntimeError::FlushTiming,
            MessageErrorClass::INTERNAL,
        ),
        (
            EmitterRuntimeError::RetryTiming,
            MessageErrorClass::INTERNAL,
        ),
        (
            EmitterRuntimeError::BuildPublishBatch,
            MessageErrorClass::INTERNAL,
        ),
        (
            EmitterRuntimeError::SplitFailedBatch {
                publish_failure: "refused".to_owned(),
            },
            MessageErrorClass::INTERNAL,
        ),
    ];
    for (failure, class) in classified {
        assert_eq!(failure.batch_failure_class(), class, "{failure:?}");
    }
}

#[test]
fn emitter_error_message_prefers_printable_context() {
    let attached =
        Report::new(EmitterRuntimeError::PublishBatch).attach_printable("specific broker failure");
    assert_eq!(emitter_error_message(&attached), "specific broker failure");

    let bare = Report::new(EmitterRuntimeError::EncodeBatch);
    assert_eq!(
        emitter_error_message(&bare),
        "failed to encode emitter batch"
    );
}

#[nervix_primitives::test]
async fn publish_success_clears_retry_state_and_releases_the_caller_batch() {
    let context = emitter_context();
    let routing = DomainRouting::new(DomainRoutingSnapshot::default());
    let mut routing = DomainRoutingCache::new(routing.shared());
    let output_metrics = output_metrics(&context);
    let node = ModelName::from(&context.emitter);
    let source_filters = HashMap::default();
    let materialized_state = Vec::new();
    let mut batch_context = batch_context(
        &context,
        &mut routing,
        &output_metrics,
        &node,
        &source_filters,
        &materialized_state,
    );
    let mut state = task_state(&context);
    let mut pending_batch = Some(EmitterPublishBatch::from_batch(
        input_batch(),
        Timestamp::from_unix_nanos(100),
    ));

    state
        .handle_publish_result(
            Ok(None),
            &mut pending_batch,
            &context,
            &mut batch_context,
            EmitterPublishOutcomeContext {
                emitter_label: "test",
                codec_route: true,
                error_report: EmitterPublishErrorReport::Publish,
            },
        )
        .await;

    assert!(pending_batch.is_none());
    assert!(!state.retry.is_active());
    assert_eq!(
        context
            .runtime
            .dataflow_node_transient_state(&context.domain, "EMITTER", &context.emitter)
            .error,
        None
    );
    let mut fresh_backoff = RuntimeReconnectBackoff::default();
    assert_eq!(
        state.backoff.take_next_delay(),
        fresh_backoff.take_next_delay(),
        "success must reset the declared retry sequence"
    );
}

#[nervix_primitives::test]
async fn retryable_caller_failure_retains_the_batch_and_defers_one_retry() {
    let context = emitter_context();
    let routing = DomainRouting::new(DomainRoutingSnapshot::default());
    let mut routing = DomainRoutingCache::new(routing.shared());
    let output_metrics = output_metrics(&context);
    let node = ModelName::from(&context.emitter);
    let source_filters = HashMap::default();
    let materialized_state = Vec::new();
    let mut batch_context = batch_context(
        &context,
        &mut routing,
        &output_metrics,
        &node,
        &source_filters,
        &materialized_state,
    );
    let mut state = task_state(&context);
    state.retry.clear();
    let mut pending_batch = Some(EmitterPublishBatch::from_batch(
        input_batch(),
        Timestamp::from_unix_nanos(100),
    ));
    let failure = EmitterPublishFailure::caller(
        Report::new(EmitterRuntimeError::PublishBatch)
            .attach_printable("test emitter rejected the attempt"),
    );

    state
        .handle_publish_result(
            Err(failure),
            &mut pending_batch,
            &context,
            &mut batch_context,
            EmitterPublishOutcomeContext {
                emitter_label: "test",
                codec_route: true,
                error_report: EmitterPublishErrorReport::Publish,
            },
        )
        .await;

    assert!(pending_batch.is_none());
    assert_eq!(state.buffer.pending().len(), 1);
    assert!(state.retry.is_active());
    assert!(state.reconnect_on_wake);
    assert_eq!(
        context
            .runtime
            .dataflow_node_transient_state(&context.domain, "EMITTER", &context.emitter)
            .error,
        Some("test emitter rejected the attempt".to_string())
    );
}

#[nervix_primitives::test]
async fn terminal_buffer_failure_drains_and_routes_every_owned_batch() {
    let context = emitter_context();
    let routing = DomainRouting::new(DomainRoutingSnapshot::default());
    let mut routing = DomainRoutingCache::new(routing.shared());
    let output_metrics = output_metrics(&context);
    let node = ModelName::from(&context.emitter);
    let source_filters = HashMap::default();
    let materialized_state = Vec::new();
    let mut batch_context = batch_context(
        &context,
        &mut routing,
        &output_metrics,
        &node,
        &source_filters,
        &materialized_state,
    );
    let mut state = task_state(&context);
    state
        .buffer
        .push(
            &context,
            EmitterPublishBatch::from_batch(input_batch(), Timestamp::from_unix_nanos(100)),
        )
        .expect("test batch must buffer");
    let failure = EmitterPublishFailure::buffer(
        Report::new(EmitterRuntimeError::EncodeBatch).attach_printable("test encoding failed"),
    );
    let mut pending_batch = None;

    state
        .handle_publish_result(
            Err(failure),
            &mut pending_batch,
            &context,
            &mut batch_context,
            EmitterPublishOutcomeContext {
                emitter_label: "test",
                codec_route: true,
                error_report: EmitterPublishErrorReport::Flush,
            },
        )
        .await;

    assert!(state.buffer.is_empty());
    assert!(!state.retry.is_active());
    assert_eq!(
        context
            .runtime
            .dataflow_node_transient_state(&context.domain, "EMITTER", &context.emitter)
            .error,
        Some("test encoding failed".to_string())
    );
}

/// Once the domain's teardown has asked what the emitter holds, a failed attempt settles nothing
/// more: the record stays with the emitter, which counts it, no retry is scheduled, and no error arm
/// decides about it. The emitter remembers only an attempt the teardown's deadline ended, because
/// its destination may have taken the record.
#[nervix_primitives::test]
async fn a_failed_attempt_leaves_its_record_with_the_emitter_once_the_teardown_asked() {
    for (failure, ended_by_the_deadline) in [
        (EmitterRuntimeError::PublishBatch, false),
        (EmitterRuntimeError::EncodeBatch, false),
        (EmitterRuntimeError::StopDeadlineElapsed, true),
    ] {
        nervix_primitives::task::consume_budget().await;
        let context = emitter_context();
        let routing = DomainRouting::new(DomainRoutingSnapshot::default());
        let mut routing = DomainRoutingCache::new(routing.shared());
        let output_metrics = output_metrics(&context);
        let node = ModelName::from(&context.emitter);
        let source_filters = HashMap::default();
        let mut batch_context = batch_context(
            &context,
            &mut routing,
            &output_metrics,
            &node,
            &source_filters,
            &[],
        );
        let mut state = task_state(&context);
        state.retry.clear();
        state.give_up = EmitterGiveUp::new(Some(std::time::Duration::ZERO));
        let (acks, completion) = AckSet::root();
        let batch = EmitterPublishBatch::from_batch(
            input_batch_with(1, 0, acks),
            Timestamp::from_unix_nanos(100),
        );
        state
            .buffer
            .push(&context, batch)
            .expect("test batch must buffer");
        context.cut_report.ask();
        let mut pending_batch = None;

        state
            .handle_publish_result(
                Err(EmitterPublishFailure::buffer(Report::new(failure.clone()))),
                &mut pending_batch,
                &context,
                &mut batch_context,
                EmitterPublishOutcomeContext {
                    emitter_label: "test",
                    codec_route: true,
                    error_report: EmitterPublishErrorReport::Flush,
                },
            )
            .await;

        assert_eq!(state.buffer.unresolved_messages(), 1, "{failure:?}");
        assert!(!state.retry.is_active(), "{failure:?}");
        assert_eq!(state.attempt_cut, ended_by_the_deadline, "{failure:?}");
        let mut heard = std::pin::pin!(completion.wait());
        assert!(
            futures_util::poll!(heard.as_mut()).is_pending(),
            "{failure:?}: nothing has answered the record yet"
        );
    }
}

/// Records whose `GIVE UP AFTER` passes after the teardown asked what the emitter holds reach no
/// error arm any more: the emitter still holds them, and counts them once.
#[nervix_primitives::test]
async fn a_record_given_up_once_the_teardown_keeps_failures_is_refused_and_counted_as_cut() {
    let context = emitter_context();
    let routing = DomainRouting::new(DomainRoutingSnapshot::default());
    let mut routing = DomainRoutingCache::new(routing.shared());
    let output_metrics = output_metrics(&context);
    let node = ModelName::from(&context.emitter);
    let source_filters = HashMap::default();
    let mut batch_context = batch_context(
        &context,
        &mut routing,
        &output_metrics,
        &node,
        &source_filters,
        &[],
    );
    let mut state = task_state(&context);
    state.give_up = EmitterGiveUp::new(Some(std::time::Duration::ZERO));
    let (acks, completion) = AckSet::root();
    let batch = EmitterPublishBatch::from_batch(
        input_batch_with(1, 0, acks),
        Timestamp::from_unix_nanos(100),
    );
    state
        .buffer
        .push(&context, batch)
        .expect("test batch must buffer");
    state
        .give_up
        .record_unavailable(&mut state.buffer, "the destination is down", None);
    context.cut_report.keep_failures();

    let gave_up = state.give_up_due_work(&context, &mut batch_context).await;

    assert_eq!(gave_up, Some(true));
    assert_eq!(state.buffer.unresolved_messages(), 0);
    assert_eq!(state.give_up.unresolved_messages(), 0);
    assert_eq!(context.cut_report.kept_failures(), 1);
    assert!(
        matches!(completion.wait().await, AckOutcome::NoAck(_)),
        "the record's source hears that it was not delivered"
    );
}

#[nervix_primitives::test]
async fn a_terminal_failure_counts_the_rows_delivered_before_it_as_sent() {
    let context = emitter_context();
    let routing = DomainRouting::new(DomainRoutingSnapshot::default());
    let mut routing = DomainRoutingCache::new(routing.shared());
    let output_metrics = output_metrics(&context);
    let node = ModelName::from(&context.emitter);
    let source_filters = HashMap::default();
    let materialized_state = Vec::new();
    let mut batch_context = batch_context(
        &context,
        &mut routing,
        &output_metrics,
        &node,
        &source_filters,
        &materialized_state,
    );
    let mut state = task_state(&context);
    let mut messages = Vec::with_capacity(2);
    for value in [1, 2] {
        messages.push(RelayMessage {
            key: None,
            record: test_runtime_row([("value".to_string(), RuntimeValue::I64(value))]),
            acks: AckSet::empty(),
        });
    }
    let two_rows =
        RelayRecordBatch::from_messages(crate::runtime::test_fixtures::input_schema(), messages)
            .expect("the test records match the emitter input schema");
    let mut batch = EmitterPublishBatch::from_batch(two_rows, Timestamp::from_unix_nanos(100));
    batch
        .mark_delivered(0, DeliveredAcknowledgements::Host)
        .expect("an earlier attempt delivered the first row");
    state
        .buffer
        .push(&context, batch)
        .expect("test batch must buffer");
    let failure = EmitterPublishFailure::buffer(
        Report::new(EmitterRuntimeError::EncodeBatch).attach_printable("test encoding failed"),
    );
    let mut pending_batch = None;

    state
        .handle_publish_result(
            Err(failure),
            &mut pending_batch,
            &context,
            &mut batch_context,
            EmitterPublishOutcomeContext {
                emitter_label: "test",
                codec_route: true,
                error_report: EmitterPublishErrorReport::Flush,
            },
        )
        .await;

    let sent = context.runtime.inner.metrics.dataflow_edge_statistics(
        &context.domain,
        &nervix_dataflow_graph::DataflowMetricRef::new(
            "EMITTER",
            context.emitter.as_str(),
            "sent",
            None::<String>,
        ),
    );
    assert_eq!(
        sent.messages_total, 1,
        "the delivered row is sent, and the row the failure routes is not"
    );
    assert!(state.buffer.is_empty());
}

#[nervix_primitives::test]
async fn emitter_context_reports_configuration_and_publish_failures() {
    let context = emitter_context();
    let mut events = context.runtime.events().subscribe();
    let kind = nervix_models::EmitterEntityKind::Nats(nervix_models::NatsEmitterEntity::Subject);
    let (finished_by, _) = watch::channel(None);
    let connector = EmitterConnectorState::opened(Box::new(HoldingEmitter {
        kind,
        answer: || Ok(EmitterFinish::NothingHeld),
        finished_by,
    }));
    let planned_label = kind.connector().keyword();
    let opened_label = connector.connector_label(planned_label);

    context.report_init_error(planned_label, "init failed");
    context.report_publish_error(&opened_label, "publish failed");
    context.report_flush_error(&opened_label, "flush failed");
    let close_error =
        Report::new(EmitterRuntimeError::CloseConnector).attach_printable("close failed");
    context.report_close_error(kind, &close_error);
    assert!(
        context
            .parse_flush_policy(&FlushPolicy::Each {
                interval: "not-a-duration".to_string(),
                max_batch_size: "1MiB".to_string()
            })
            .is_none()
    );

    let mut messages = Vec::with_capacity(5);
    for _ in 0..5 {
        nervix_primitives::task::consume_budget().await;
        let RuntimeEvent::Error(message) =
            events.recv().await.expect("error event must be emitted");
        messages.push(message);
    }
    let texts: Vec<_> = messages[..4]
        .iter()
        .map(|event| event.message.as_str())
        .collect();
    assert_eq!(
        texts,
        [
            "failed to initialize NATS emitter 'output' in domain 'emitter_tests': init failed",
            "failed to publish NATS message for emitter 'output' in domain 'emitter_tests': \
             publish failed",
            "failed to flush NATS rows for emitter 'output' in domain 'emitter_tests': flush \
             failed",
            "failed to close NATS emitter 'output' in domain 'emitter_tests': close failed",
        ]
    );
    assert!(messages[4].message.contains(
        "emitter 'output' in domain 'emitter_tests' has an invalid flush policy: invalid \
         flush_each 'not-a-duration'"
    ));
    // A connector failure the emitter recovered from is no classified error of a record.
    assert!(messages.iter().all(|event| event.error.is_none()));
}

#[nervix_primitives::test]
async fn connector_status_progress_keeps_publish_and_commit_failures() {
    use meticulous::OptionExt as _;

    for kind in [EmitterRetryKind::Infrastructure, EmitterRetryKind::Commit] {
        let context = emitter_context();
        let host = context.emitter_host();
        let reason = "the broker did not answer within ACK TIMEOUT 10s";
        let backoff = Duration::from_secs(1);
        context.record_retry(reason, backoff, kind, None, None);

        host.clear_transient_error();

        let failure = context
            .status
            .snapshot()
            .assured("connection progress preserves the task's unresolved failure");
        assert_eq!(failure.error, reason);
        let retry = failure
            .retry
            .as_ref()
            .assured("record_retry supplied the pending retry");
        assert_eq!(retry.kind, kind);
        assert_eq!(retry.reconnect.backoff, backoff);

        context.status.clear();
        assert!(context.status.snapshot().is_none());
    }
}

#[nervix_primitives::test]
async fn connector_and_task_failures_are_both_described() {
    let context = emitter_context();
    let host = context.emitter_host();
    let task_reason = "mqtt client refused the record: Request channel is full";
    let connector_reason = "resolving MQTT host 'mqtt.nervix.test' failed: the name does not exist";
    let backoff = Duration::from_secs(1);

    context.record_retry(
        task_reason,
        backoff,
        EmitterRetryKind::Infrastructure,
        None,
        None,
    );
    host.record_transient_error(connector_reason.to_string(), Duration::from_millis(25));

    let observed = transient_error(&context).assured("both failures remain published");
    assert!(observed.contains(task_reason), "{observed}");
    assert!(observed.contains(connector_reason), "{observed}");

    let selected = context
        .status
        .snapshot()
        .assured("the task retry is active");
    let retry = selected.retry.as_ref().assured("the task selected a retry");
    assert_eq!(retry.kind, EmitterRetryKind::Infrastructure);
    assert_eq!(retry.reconnect.backoff, backoff);

    host.clear_transient_error();
    assert_eq!(transient_error(&context).as_deref(), Some(task_reason));
    host.record_transient_error(connector_reason.to_string(), Duration::from_millis(25));
    context.status.clear();
    assert_eq!(transient_error(&context).as_deref(), Some(connector_reason));
    host.clear_transient_error();
    assert!(context.status.snapshot().is_none());
}

#[nervix_primitives::test]
async fn connector_status_failure_survives_task_success() {
    let context = emitter_context();
    let host = context.emitter_host();
    let reason = "the MQTT connection is unavailable";
    host.record_transient_error(reason.to_string(), Duration::from_millis(25));

    context.status.clear();

    assert_eq!(transient_error(&context).as_deref(), Some(reason));
    host.clear_transient_error();
    assert!(context.status.snapshot().is_none());
}

#[nervix_primitives::test]
async fn emitter_host_delegates_runtime_services_and_reports_batch_failures() {
    let context = emitter_context();
    let host = context.emitter_host();
    let mut events = context.runtime.events().subscribe();

    host.record_transient_error(
        "broker temporarily unavailable".to_string(),
        Duration::from_millis(25),
    );
    assert_eq!(
        context
            .runtime
            .dataflow_node_transient_state(&context.domain, "EMITTER", &context.emitter)
            .error,
        Some("broker temporarily unavailable".to_string())
    );
    assert!(
        context
            .runtime
            .dataflow_node_transient_state(&context.domain, "EMITTER", &context.emitter)
            .reconnect_backoff
            .is_some()
    );
    host.clear_transient_error();
    assert_eq!(
        context
            .runtime
            .dataflow_node_transient_state(&context.domain, "EMITTER", &context.emitter)
            .error,
        None
    );

    host.report_error("connector background error".to_string());
    let RuntimeEvent::Error(message) = events
        .recv()
        .await
        .expect("the host must publish the event");
    assert_eq!(
        message,
        RuntimeErrorEvent {
            message: "emitter error for emitter 'output' in domain 'emitter_tests': connector \
                      background error"
                .to_string(),
            error: None,
        }
    );
    assert_eq!(host.staging_directory(), context.runtime.temp_dir());

    let (logged_acks, logged_completion) = AckSet::root();
    let logged_acks = EmitterRecordAcknowledgements::new(logged_acks);
    host.handle_batch_failure(
        &logged_acks,
        MessageErrorClass::REFUSED,
        "publish failed".to_string(),
    );
    let logged_report = "emitter 'output' batch failure in domain 'emitter_tests': publish failed";
    let RuntimeEvent::Error(message) = events
        .recv()
        .await
        .expect("the batch failure must publish an event");
    assert_eq!(
        message,
        RuntimeErrorEvent {
            message: logged_report.to_string(),
            error: Some(ReportedError {
                class: MessageErrorClass::REFUSED,
                node: NodeRef::new(ModelKind::Emitter, context.emitter.clone()),
            }),
        }
    );
    assert_eq!(
        logged_completion.wait().await,
        AckOutcome::NoAck(logged_report.to_string())
    );
}

#[nervix_primitives::test]
async fn emitter_acknowledgement_handle_preserves_ack_lifecycle() {
    let (acks, mut completion) = AckSet::root();
    let acks = EmitterRecordAcknowledgements::new(acks);

    assert!(!acks.is_empty());
    acks.keep_alive();
    assert_eq!(completion.wait_for_progress().await, AckProgress::Alive);
    acks.acknowledge();
    assert_eq!(completion.wait().await, AckOutcome::Ack);
    assert!(EmitterRecordAcknowledgements::new(AckSet::empty()).is_empty());
}

/// The beat that keeps the acknowledgements of an emitter's buffered work alive waits the
/// cluster's committed `REMOTE_ACK_ALIVE_INTERVAL`, the interval a remote receiver reports a
/// delivery's records at, rather than the parameter's default.
#[nervix_primitives::test(start_paused = true)]
async fn buffered_work_is_kept_alive_at_the_committed_alive_interval() {
    let context = emitter_context();
    let committed = Duration::from_millis(300);
    commit_remote_ack_alive_interval(&context.runtime, committed);
    let mut state = task_state(&context);
    let (acks, _completion) = AckSet::root();
    state
        .keepalive
        .include_batch(&EmitterPublishBatch::from_batch(
            input_batch_with(1, 0, acks),
            Timestamp::from_unix_nanos(0),
        ));

    nervix_primitives::time::advance(committed - Duration::from_millis(1)).await;
    assert!(
        !state.keepalive.take_due(),
        "the beat of buffered work waits the committed alive interval"
    );
    nervix_primitives::time::advance(Duration::from_millis(1)).await;
    assert!(
        state.keepalive.take_due(),
        "the beat of buffered work is due once the committed alive interval has passed"
    );
}

/// A scheduled retry reports the acknowledgements it holds alive every committed
/// `REMOTE_ACK_ALIVE_INTERVAL` until it runs, rather than every default interval.
#[nervix_primitives::test(start_paused = true)]
async fn a_retry_keeps_its_held_acknowledgements_alive_at_the_committed_alive_interval() {
    let context = emitter_context();
    let committed = Duration::from_millis(300);
    commit_remote_ack_alive_interval(&context.runtime, committed);
    let mut state = task_state(&context);
    let (acks, mut completion) = AckSet::root();
    state.retry.defer(
        &context,
        EmitterRetryDeferral {
            cause: EmitterRetryCause::Publish,
            wait: Duration::from_secs(60),
            acks: EmitterAcknowledgements::from(acks),
            waiting_for_stall_clear: false,
            reason: None,
            kind: EmitterRetryKind::Infrastructure,
            give_up_at: None,
            hint: None,
        },
    );

    nervix_primitives::time::advance(committed - Duration::from_millis(1)).await;
    assert!(!state.retry.retry_is_due());
    assert!(
        futures_util::FutureExt::now_or_never(completion.wait_for_progress()).is_none(),
        "the retry reports nothing before the committed alive interval has passed"
    );
    nervix_primitives::time::advance(Duration::from_millis(1)).await;
    assert!(!state.retry.retry_is_due());
    assert_eq!(
        completion.wait_for_progress().await,
        AckProgress::Alive,
        "the retry reports its held acknowledgements once the committed alive interval has passed"
    );
}

/// An emitter whose transport client still holds records once the loop ends. It answers its
/// finish as `answer` says and reports the deadline the host finished it by.
struct HoldingEmitter {
    kind: nervix_models::EmitterEntityKind,
    answer: fn() -> EmitterFinishResult,
    finished_by: watch::Sender<Option<Instant>>,
}

/// An emitter whose finish answers on its deadline or far past it, either that its client still
/// held three records or that it held nothing.
struct DeadlineFinishEmitter {
    overrun: bool,
    unsent: bool,
}

#[async_trait::async_trait]
impl EmitterLifecycle for DeadlineFinishEmitter {
    fn kind(&self) -> nervix_models::EmitterEntityKind {
        nervix_models::EmitterEntityKind::Kafka(nervix_models::KafkaEmitterEntity::Topic)
    }

    async fn finish(&mut self, deadline: Instant) -> EmitterFinishResult {
        if self.overrun {
            // Far past any bound the host once kept beside the deadline.
            nervix_primitives::time::sleep_until(deadline + FINISH_OVERRUN).await;
        } else {
            nervix_primitives::time::sleep_until(deadline).await;
            nervix_primitives::task::yield_now().await;
        }
        if !self.unsent {
            return Ok(EmitterFinish::NothingHeld);
        }
        Err(Report::new(EmitterFinishError::Unsent {
            connector: "test",
            records: 3,
        }))
    }
}

#[async_trait::async_trait]
impl EmitterConnector for DeadlineFinishEmitter {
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

async fn stop_drain_with_emitter(
    connector: &mut EmitterConnectorState,
    deadline: Instant,
) -> EmitterStopDrainOutcome {
    let fault_injection = ConfiguredFaultInjection::default();
    let mut backoff = RuntimeReconnectBackoff::default();
    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let (_stop_tx, mut stop_rx) = watch::channel(Some(deadline));
    let mut give_up = EmitterGiveUp::new(None);
    let mut control = EmitterPublishControl {
        fault_injection: &fault_injection,
        shutdown_rx: &mut shutdown_rx,
        stop_rx: &mut stop_rx,
        backoff: &mut backoff,
        give_up: &mut give_up,
    };
    let context = emitter_context();
    let mut buffer = EmitterBatchBuffer::default();
    connector
        .drain_for_stop(
            "test",
            &context,
            &mut control,
            &mut buffer,
            deadline,
            EmitterPublishAttemptKind::Initial,
        )
        .await
}

#[nervix_primitives::test(start_paused = true)]
async fn a_stop_keeps_the_finish_answer_given_on_its_deadline() {
    let mut connector = EmitterConnectorState::opened(Box::new(DeadlineFinishEmitter {
        overrun: false,
        unsent: true,
    }));
    let deadline = Instant::now() + Duration::from_secs(1);

    match stop_drain_with_emitter(&mut connector, deadline).await {
        EmitterStopDrainOutcome::Failed(error) => {
            assert_eq!(
                error.current_context(),
                &EmitterRuntimeError::FinishTransport
            );
            assert_eq!(
                emitter_error_message(&error),
                "test emitter's transport client still held 3 records when its finish deadline \
                 passed"
            );
        }
        _ => panic!("the emitter's own finish outcome must win the deadline race"),
    }
}

/// How far past its deadline an overrunning finish answers: far longer than any bound the host
/// once kept beside the deadline.
const FINISH_OVERRUN: Duration = Duration::from_secs(600);

/// A finish answers by the deadline it is given. The host waits for the answer of one that
/// overruns it, with no limit of its own, and a finish that reports its own failure keeps that
/// failure, with the count of records its client still held, however late it answers.
#[nervix_primitives::test(start_paused = true)]
async fn a_stop_waits_for_a_finish_that_overruns_its_deadline_and_keeps_its_failure() {
    let mut connector = EmitterConnectorState::opened(Box::new(DeadlineFinishEmitter {
        overrun: true,
        unsent: true,
    }));
    let deadline = Instant::now() + Duration::from_secs(1);

    let outcome = stop_drain_with_emitter(&mut connector, deadline).await;

    assert!(
        Instant::now() >= deadline + FINISH_OVERRUN,
        "the stop waited for the finish's answer"
    );
    match outcome {
        EmitterStopDrainOutcome::Failed(error) => {
            assert_eq!(
                emitter_error_message(&error),
                "test emitter's transport client still held 3 records when its finish deadline \
                 passed"
            );
        }
        _ => panic!("a finish that reports its own failure keeps it, however late"),
    }
}

/// A finish that reports success only after its deadline did not finish by it, so the stop
/// reports the deadline as elapsed once the finish answers.
#[nervix_primitives::test(start_paused = true)]
async fn a_stop_reports_its_deadline_elapsed_for_a_finish_that_succeeds_after_it() {
    let mut connector = EmitterConnectorState::opened(Box::new(DeadlineFinishEmitter {
        overrun: true,
        unsent: false,
    }));
    let deadline = Instant::now() + Duration::from_secs(1);

    let outcome = stop_drain_with_emitter(&mut connector, deadline).await;

    assert!(
        Instant::now() >= deadline + FINISH_OVERRUN,
        "the stop waited for the finish's answer"
    );
    assert!(matches!(outcome, EmitterStopDrainOutcome::DeadlineElapsed));
}

#[async_trait::async_trait]
impl EmitterLifecycle for HoldingEmitter {
    fn kind(&self) -> nervix_models::EmitterEntityKind {
        self.kind
    }

    async fn finish(&mut self, deadline: Instant) -> EmitterFinishResult {
        self.finished_by.send_replace(Some(deadline));
        (self.answer)()
    }
}

#[async_trait::async_trait]
impl EmitterConnector for HoldingEmitter {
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

/// The state of an emitter whose open emitter is a [`HoldingEmitter`] answering `answer`, and what
/// reports the deadline that emitter was finished by.
fn holding_task_state(
    context: &EmitterConnectorContext,
    answer: fn() -> EmitterFinishResult,
) -> (EmitterTaskState, watch::Receiver<Option<Instant>>) {
    let (finished_by, finished) = watch::channel(None);
    let state = EmitterTaskState::new(
        EmitterConnectorState::opened(Box::new(HoldingEmitter {
            kind: nervix_models::EmitterEntityKind::Kafka(nervix_models::KafkaEmitterEntity::Topic),
            answer,
            finished_by,
        })),
        EmitterBatchBuffer::default(),
        RuntimeReconnectBackoff::default(),
        EmitterGiveUp::new(None),
        context,
    );
    (state, finished)
}

fn transient_error(context: &EmitterConnectorContext) -> Option<String> {
    context
        .runtime
        .dataflow_node_transient_state(&context.domain, "EMITTER", &context.emitter)
        .error
}

#[nervix_primitives::test]
async fn teardown_finishes_the_emitter_by_the_deadline_its_stopping_execution_gave() {
    let context = emitter_context();
    let (mut state, finished) = holding_task_state(&context, || Ok(EmitterFinish::Flushed));
    let deadline = Instant::now() + Duration::from_secs(5);

    state
        .finish_after_loop(&context, "test", EmitterEnding::Teardown, Some(deadline))
        .await;

    assert_eq!(
        *finished.borrow(),
        Some(deadline),
        "teardown finishes the emitter by the deadline on the task's stop signal"
    );
    assert_eq!(
        transient_error(&context),
        None,
        "a client that sent what it held leaves no transient error"
    );
}

#[nervix_primitives::test]
async fn teardown_reports_the_records_a_finish_left_unsent() {
    let context = emitter_context();
    let mut events = context.runtime.events().subscribe();
    let (mut state, _finished) = holding_task_state(&context, || {
        Err(Report::new(EmitterFinishError::Unsent {
            connector: "test",
            records: 2,
        }))
    });

    state
        .finish_after_loop(
            &context,
            "test",
            EmitterEnding::Teardown,
            Some(Instant::now()),
        )
        .await;

    let error = transient_error(&context).expect("an unsent finish is the transient error");
    assert_eq!(
        error,
        "test emitter's transport client still held 2 records when its finish deadline passed"
    );
    let RuntimeEvent::Error(message) = events
        .recv()
        .await
        .expect("the unsent finish publishes an error event");
    assert_eq!(
        message.message,
        "emitter 'output' in domain 'emitter_tests' stopped before its test transport client sent \
         every record it held: test emitter's transport client still held 2 records when its \
         finish deadline passed"
    );
}

#[nervix_primitives::test]
async fn a_task_ended_without_a_stop_deadline_leaves_its_emitter_unfinished() {
    let context = emitter_context();
    let (mut state, finished) = holding_task_state(&context, || Ok(EmitterFinish::Flushed));

    state
        .finish_after_loop(&context, "test", EmitterEnding::InteractionStopped, None)
        .await;

    assert_eq!(
        *finished.borrow(),
        None,
        "nothing bounds a finish the task was given no deadline for"
    );
}

#[nervix_primitives::test]
async fn an_emitter_without_an_open_emitter_holds_nothing_to_finish() {
    let context = emitter_context();
    let mut connector = EmitterConnectorState::Unavailable {
        external_code: None,
        retry_open: None,
        reason: "test emitter is unavailable".to_string(),
    };

    let finished = connector
        .finish_transport(&context, Instant::now())
        .await
        .expect("an emitter without a client has nothing to send");

    assert_eq!(finished, EmitterFinish::NothingHeld);
}

#[test]
fn emitter_outcomes_follow_both_failure_owners_and_end_with_the_task_binding() {
    let context = emitter_context();
    let status = context.status.clone();
    let binding = context
        .interactions
        .bind_failure_source(move || status.failures().is_some());
    let observed = |expected: &str| {
        assert!(context.interactions.describe_lines().iter().any(|line| {
            line.starts_with("nervix_emitter_transient_failure{") && line.ends_with(expected)
        }));
    };
    observed("value=0");
    context.record_failure("publish failed");
    context
        .status
        .fail_connector("connection failed".to_owned(), None);
    observed("value=1");
    context.status.clear();
    observed("value=1");
    context.status.clear_connector();
    observed("value=0");
    context
        .status
        .fail_connector("connection failed".to_owned(), None);
    context.record_failure("publish failed");
    context.status.clear_connector();
    observed("value=1");
    context.status.clear();
    observed("value=0");
    context.record_failure("ending with unresolved work");
    drop(binding);
    observed("value=0");
}

#[test]
fn an_emitter_keeps_what_its_error_arms_read_of_a_row_only_when_they_read_rows() {
    let context = emitter_context();
    let routing = DomainRouting::new(DomainRoutingSnapshot::default());
    let mut routing = DomainRoutingCache::new(routing.shared());
    let output_metrics = output_metrics(&context);
    let node = ModelName::from(&context.emitter);
    let source_filters = HashMap::default();
    let state = HashMap::from_iter([(
        "relay_state.settings.label".to_string(),
        RuntimeValue::String("north-ready".to_string()),
    )]);
    let at = Timestamp::from_unix_nanos(100);
    // The route built the published row, whose value is 1, from the source row whose value is 7.
    let source = input_batch_with(7, 0, AckSet::empty());
    let failed_input = |batch_context: &EmitterBatchContext<'_>| {
        batch_context
            .with_error_route_inputs(
                EmitterPublishBatch::from_batch(input_batch(), at),
                Some(RouteSourceRows::new(SourceRecords::of(&source), vec![0])),
                &state,
            )
            .expect("one source row for the one published row")
            .rejected_record_input(0)
            .expect("the published row has what its error arms read")
    };

    // Arms that read only the error keep nothing more than the row the emitter publishes.
    {
        let logging = batch_context(
            &context,
            &mut routing,
            &output_metrics,
            &node,
            &source_filters,
            &[],
        );
        let input = failed_input(&logging);
        assert_eq!(
            input.record.value("value").expect("readable value"),
            Some(RuntimeValue::I64(1))
        );
        assert!(input.partial_output.is_none());
        assert!(input.materialized_state.is_empty());
    }

    let sending = EmitterBatchContext {
        error_arms_read_rows: true,
        ..batch_context(
            &context,
            &mut routing,
            &output_metrics,
            &node,
            &source_filters,
            &[],
        )
    };
    let input = failed_input(&sending);
    assert_eq!(
        input.record.value("value").expect("readable value"),
        Some(RuntimeValue::I64(7)),
        "an error arm that sends to a relay reads the source row"
    );
    assert!(input.partial_output.is_some());
    assert_eq!(input.materialized_state, state);

    // Rows that are their own source rows, read with no state, need nothing kept.
    let input = sending
        .with_error_route_inputs(
            EmitterPublishBatch::from_batch(input_batch(), at),
            None,
            &HashMap::default(),
        )
        .expect("nothing to keep is never a failure")
        .rejected_record_input(0)
        .expect("the published row is its own input");
    assert_eq!(
        input.record.value("value").expect("readable value"),
        Some(RuntimeValue::I64(1))
    );
    assert!(input.materialized_state.is_empty());
}

#[nervix_primitives::test]
async fn a_failed_batch_missing_its_kept_source_rows_is_reported_and_refused() {
    let context = emitter_context();
    let routing = DomainRouting::new(DomainRoutingSnapshot::default());
    let mut routing = DomainRoutingCache::new(routing.shared());
    let output_metrics = output_metrics(&context);
    let node = ModelName::from(&context.emitter);
    let source_filters = HashMap::default();
    let mut batch_context = EmitterBatchContext {
        error_arms_read_rows: true,
        ..batch_context(
            &context,
            &mut routing,
            &output_metrics,
            &node,
            &source_filters,
            &[],
        )
    };
    let (acks, completion) = AckSet::root();
    let source = input_batch();
    // The kept inputs name a source row the source batch does not have.
    let batch = EmitterPublishBatch::from_batch(
        input_batch_with(1, 0, acks),
        Timestamp::from_unix_nanos(100),
    )
    .with_error_route_inputs(ErrorRouteInputs::new(
        Some(RouteSourceRows::new(SourceRecords::of(&source), vec![4])),
        HashMap::default(),
    ))
    .expect("the inputs name one source row for the one published row");

    batch_context
        .handle_publish_error_batches(
            vec![batch],
            "terminal publish refusal".to_owned(),
            EmitterBatchFailure::REFUSED,
        )
        .await;

    let AckOutcome::NoAck(reason) = completion.wait().await else {
        panic!("the row is refused with the batch failure");
    };
    assert!(
        reason.contains("has no source row"),
        "the batch failure names the missing source row: {reason}"
    );
    assert!(!context.interactions.describe_lines().iter().any(|line| {
        line.starts_with("nervix_emitter_records_failed_total{") && line.ends_with("total=1")
    }));
}

/// A drop releases as done what a failed batch still holds, a batch that can no longer name its rows
/// included: the dropped emitter hands none of them to its error arms, refuses none and reports no
/// failure.
#[nervix_primitives::test]
async fn a_dropped_emitter_releases_a_failed_batch_missing_its_kept_source_rows() {
    let context = emitter_context();
    let routing = DomainRouting::new(DomainRoutingSnapshot::default());
    let mut routing = DomainRoutingCache::new(routing.shared());
    let output_metrics = output_metrics(&context);
    let node = ModelName::from(&context.emitter);
    let source_filters = HashMap::default();
    let requested = CancellationToken::new();
    requested.cancel();
    let mut batch_context = EmitterBatchContext {
        error_arms_read_rows: true,
        node_drop: NodeDrop::new(requested, DiscardedWorkKind::UndeliveredRecords),
        ..batch_context(
            &context,
            &mut routing,
            &output_metrics,
            &node,
            &source_filters,
            &[],
        )
    };
    let mut events = context.runtime.subscribe_events();
    let (acks, completion) = AckSet::root();
    let source = input_batch();
    // The kept inputs name a source row the source batch does not have.
    let batch = EmitterPublishBatch::from_batch(
        input_batch_with(1, 0, acks),
        Timestamp::from_unix_nanos(100),
    )
    .with_error_route_inputs(ErrorRouteInputs::new(
        Some(RouteSourceRows::new(SourceRecords::of(&source), vec![4])),
        HashMap::default(),
    ))
    .assured("the inputs name one source row for the one published row");

    batch_context
        .handle_publish_error_batches(
            vec![batch],
            "terminal publish refusal".to_owned(),
            EmitterBatchFailure::REFUSED,
        )
        .await;

    assert_eq!(
        completion.wait().await,
        AckOutcome::Ack,
        "the drop releases the row as done"
    );
    let mut released = entity_drop::DiscardedWorkCounts::default();
    released.add(DiscardedWorkKind::UndeliveredRecords, 1);
    assert_eq!(
        batch_context.node_drop.released(),
        &released,
        "the drop counts the row once"
    );
    // Read outside the cooperative budget, which would read an event that arrived as none.
    let mut reported = std::pin::pin!(nervix_primitives::task::unconstrained(events.recv()));
    assert!(
        futures_util::poll!(reported.as_mut()).is_pending(),
        "a dropped emitter reports no failure"
    );
}

/// One message of a batch its emitter fails: what counts it while it is unresolved, its completion,
/// and the share of a second holder of the same message, which has not answered yet.
#[derive(Debug)]
struct HeldMessage {
    tracker: Arc<AckRootTracker>,
    completion: AckCompletion,
    other_holder: AckSet,
}

/// An emitter input batch of `rows` records and the messages it carries, each held by a second
/// holder too.
struct HeldInput {
    batch: RelayRecordBatch,
    messages: Vec<HeldMessage>,
}

fn held_input(rows: i64) -> HeldInput {
    let mut messages = Vec::new();
    let mut records = Vec::new();
    for value in 0..rows {
        let tracker = Arc::new(AckRootTracker::default());
        let (acks, completion) = AckSet::tracked_root(tracker.clone());
        messages.push(HeldMessage {
            tracker,
            completion,
            other_holder: acks.attached(),
        });
        records.push(RelayMessage {
            key: None,
            record: test_runtime_row([("value".to_string(), RuntimeValue::I64(value))]),
            acks,
        });
    }
    HeldInput {
        batch: RelayRecordBatch::from_messages(input_schema(), records)
            .expect("the test records match the emitter input schema"),
        messages,
    }
}

/// Fails `batch` as a whole, as a publish that ended for good does, after its emitter delivered its
/// first row and nothing else. The batch cannot name what its unresolved row's error arms would
/// read, so the failure names no row and refuses what it answers. Checks that it answered only the
/// row no attempt resolved: the delivered row's message waits for its other holder, and the other
/// row's message fails.
async fn fail_a_partly_delivered_batch(batch: EmitterPublishBatch, messages: Vec<HeldMessage>) {
    let context = emitter_context();
    let routing = DomainRouting::new(DomainRoutingSnapshot::default());
    let mut routing = DomainRoutingCache::new(routing.shared());
    let output_metrics = output_metrics(&context);
    let node = ModelName::from(&context.emitter);
    let source_filters = HashMap::default();
    let mut batch_context = EmitterBatchContext {
        error_arms_read_rows: true,
        ..batch_context(
            &context,
            &mut routing,
            &output_metrics,
            &node,
            &source_filters,
            &[],
        )
    };
    let mut batch = batch;
    batch
        .mark_delivered(0, DeliveredAcknowledgements::Host)
        .assured("the fixture batch's first row is pending before its delivery is marked");

    batch_context
        .handle_publish_error_batches(
            vec![batch],
            "terminal publish refusal".to_owned(),
            EmitterBatchFailure::REFUSED,
        )
        .await;

    let [delivered, failed] = messages
        .try_into()
        .assured("the fixture batch carries exactly two messages");
    assert_eq!(
        delivered.tracker.outstanding(),
        1,
        "the delivered row's message waits for its other holder"
    );
    let AckOutcome::NoAck(_) = failed.completion.wait().await else {
        panic!("the unresolved row's message fails with its batch");
    };
    delivered.other_holder.ack_success();
    assert_eq!(delivered.completion.wait().await, AckOutcome::Ack);
}

/// When the source rows a failed batch kept for its error route cannot be read, the batch failure
/// refuses the rows no attempt resolved and no other: a row the emitter delivered was answered once,
/// as it resolved.
#[nervix_primitives::test]
async fn a_failed_batch_whose_kept_rows_cannot_be_read_answers_only_its_unresolved_rows() {
    let HeldInput { batch, messages } = held_input(2);
    let source = input_batch();
    // The kept inputs name, for the second published row, a source row the source batch does not
    // have.
    let batch = EmitterPublishBatch::from_batch(batch, Timestamp::from_unix_nanos(100))
        .with_error_route_inputs(ErrorRouteInputs::new(
            Some(RouteSourceRows::new(SourceRecords::of(&source), vec![0, 4])),
            HashMap::default(),
        ))
        .expect("the inputs name one source row for each published row");
    fail_a_partly_delivered_batch(batch, messages).await;
}

/// When a failed batch cannot be split into its messages, the batch failure refuses the rows no
/// attempt resolved and no other: a row the emitter delivered was answered once, as it resolved.
#[nervix_primitives::test]
async fn a_failed_batch_that_cannot_be_split_answers_only_its_unresolved_rows() {
    let HeldInput {
        mut batch,
        messages,
    } = held_input(2);
    // The batch's branch keys no longer name each of its rows, so it cannot become messages.
    batch.keys.truncate(1);
    let batch = EmitterPublishBatch::from_batch(batch, Timestamp::from_unix_nanos(100));
    fail_a_partly_delivered_batch(batch, messages).await;
}

#[nervix_primitives::test]
async fn emitter_outcomes_terminal_failure_counts_only_rows_routed_to_message_policy() {
    let context = emitter_context();
    let routing = DomainRouting::new(DomainRoutingSnapshot::default());
    let mut routing = DomainRoutingCache::new(routing.shared());
    let output_metrics = output_metrics(&context);
    let node = ModelName::from(&context.emitter);
    let source_filters = HashMap::default();
    let mut batch_context = batch_context(
        &context,
        &mut routing,
        &output_metrics,
        &node,
        &source_filters,
        &[],
    );
    let at = Timestamp::from_unix_nanos(100);
    let mut delivered = EmitterPublishBatch::from_batch(input_batch(), at);
    delivered
        .mark_delivered(0, DeliveredAcknowledgements::Host)
        .assured("fixture delivery");
    let mut rejected = EmitterPublishBatch::from_batch(input_batch(), at);
    rejected
        .mark_rejected_after_delivery(0, std::future::ready(()))
        .await
        .assured("fixture rejection settled");
    let unresolved = EmitterPublishBatch::from_batch(input_batch(), at);
    batch_context
        .handle_publish_error_batches(
            vec![delivered, rejected, unresolved],
            "terminal publish refusal".to_owned(),
            EmitterBatchFailure::REFUSED,
        )
        .await;
    assert!(context.interactions.describe_lines().iter().any(|line| {
        line.starts_with("nervix_emitter_records_failed_total{") && line.ends_with("total=1")
    }));
}

fn pooled_client_spec(entries: &[(&str, &str)]) -> EmitterClientSpec {
    EmitterClientSpec {
        name: crate::runtime::test_fixtures::named("database"),
        config: nervix_connector::ResolvedClientConfig {
            entries: entries
                .iter()
                .map(|(key, value)| nervix_models::ClientConfigEntry {
                    key: key.to_string(),
                    value: value.to_string(),
                })
                .collect(),
            mounts: None,
        },
    }
}

fn pooled_client_bounds() -> nervix_models::ClientPoolBounds {
    nervix_models::ClientPoolBounds::new(0, std::num::NonZeroU32::MIN).assured("zero is below one")
}

fn pooled_client_key(
    context: &EmitterConnectorContext,
) -> crate::runtime::shared_clients::SharedClientKey {
    crate::runtime::shared_clients::SharedClientKey::pooled(
        &context.domain,
        &crate::runtime::test_fixtures::named::<ClientName>("database"),
        None,
    )
}

/// The node's outward TLS policy and the end of the emitter's task reach its connector through
/// the handle, and an emitter whose host leased it no pooled client is refused one by name.
#[nervix_primitives::test]
async fn emitter_host_hands_over_the_nodes_tls_policy_and_the_end_of_its_task() {
    let context = emitter_context();
    let host = context.emitter_host();

    assert!(
        StdArc::ptr_eq(
            &host.tls_policy().provider(),
            &context.runtime.outward_tls().provider()
        ),
        "the handle hands over the node's own policy publication"
    );

    let task_end = host.cancellation();
    assert!(!task_end.is_cancelled());
    // The emitter's task holds the guard that ends it; the context and the handle only observe.
    drop(context.task_end.clone().drop_guard());
    assert!(
        task_end.is_cancelled(),
        "the end of the emitter's task ends the instance for its connector"
    );

    let unleased = host
        .pool::<nervix_connector_fake::FakePooledClient>()
        .err()
        .assured("the host leased this emitter no pooled client");
    assert_eq!(
        *unleased.current_context(),
        nervix_connector::HostServiceError::PooledClientNotLeased
    );
}

/// A pooled emitter's host leases its client before it opens the emitter and hands the lease over
/// in the emitter's handle. A checkout the pool does not answer at once shows as that emitter's
/// wait, and the client stays open for exactly as long as the emitter keeps the lease it took.
#[nervix_primitives::test]
async fn a_pooled_emitter_takes_its_lease_through_its_handle_and_publishes_its_own_waits() {
    let context = emitter_context();
    let lease = context
        .lease_pooled_client::<nervix_connector_fake::FakePooledClient>(
            &pooled_client_spec(&[("addr", "db.internal")]),
            pooled_client_bounds(),
        )
        .await
        .expect("the scripted pool opens");
    let host = EmitterHost::leasing(context.emitter_host(), lease);

    let taken = host
        .pool::<nervix_connector_fake::FakePooledClient>()
        .expect("the host leased this connector's pooled client");
    assert_eq!(taken.client().opening.bounds, pooled_client_bounds());
    let other = host
        .pool::<nervix_connector_fake::OtherFakePooledClient>()
        .err()
        .assured("the lease is the pooled client of the connector it was leased for");
    assert_eq!(
        *other.current_context(),
        nervix_connector::HostServiceError::PooledClientOfOtherConnector {
            leased: nervix_models::ConnectorKind::Postgres,
            requested: nervix_models::ConnectorKind::MySql,
        }
    );

    let waiter = context.registry_key();
    assert!(context.runtime.pool_wait(&waiter).is_none());
    {
        let mut pending = Box::pin(taken.checkout(std::future::pending::<()>()));
        std::future::poll_fn(|polling| {
            assert!(pending.as_mut().poll(polling).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let waiting = context
            .runtime
            .pool_wait(&waiter)
            .assured("the pending checkout shows as the emitter's wait");
        assert_eq!(
            waiting.client,
            crate::runtime::test_fixtures::named::<ClientName>("database")
        );
    }
    assert!(
        context.runtime.pool_wait(&waiter).is_none(),
        "the abandoned checkout ended its wait"
    );

    let client = pooled_client_key(&context);
    drop(host);
    assert!(
        context.runtime.inner.shared_clients.contains_key(&client),
        "the emitter keeps the client open through the lease it took"
    );
    drop(taken);
    assert!(
        !context.runtime.inner.shared_clients.contains_key(&client),
        "the last lease closes the client"
    );
    assert!(
        !context.runtime.inner.pool_waits.contains_key(&waiter),
        "the emitter's wait publication ends with its lease"
    );
}

/// A client that cannot open fails the emitter's initialization with the connector's own failure
/// beneath the client, shows as the client that could not open, and leaves nothing leased.
#[nervix_primitives::test]
async fn a_pooled_emitter_whose_client_cannot_open_fails_initialization_with_its_typed_cause() {
    let context = emitter_context();

    let error = context
        .lease_pooled_client::<nervix_connector_fake::FakePooledClient>(
            &pooled_client_spec(&[(nervix_connector_fake::REFUSE_OPEN, "")]),
            pooled_client_bounds(),
        )
        .await
        .err()
        .assured("the configuration scripts a refusal");

    assert!(matches!(
        error.current_context(),
        EmitterRuntimeError::InitializeConnector
    ));
    assert_eq!(
        error
            .frames()
            .find_map(|frame| frame.downcast_ref::<nervix_connector_fake::FakePooledClientError>()),
        Some(&nervix_connector_fake::FakePooledClientError::Refused),
        "the connector's own failure stays, typed, beneath the client"
    );
    assert_eq!(
        emitter_error_message(&error),
        "failed to open client 'database'"
    );
    assert!(
        !context
            .runtime
            .inner
            .shared_clients
            .contains_key(&pooled_client_key(&context))
    );
    assert!(
        !context
            .runtime
            .inner
            .pool_waits
            .contains_key(&context.registry_key())
    );
}

/// A pooled client that refuses its configuration says so with its own typed failure, and the
/// lease keeps that cause, so the host does not open the emitter again: no later attempt can
/// change a configuration. A lease that fails without judging the configuration is tried again.
#[nervix_primitives::test]
async fn a_pooled_client_that_refuses_its_configuration_is_not_opened_again() {
    let context = emitter_context();

    // A MongoDB client without its address: the driver is never reached.
    let refused = context
        .lease_pooled_client::<nervix_connector_mongodb::MongoDbClient>(
            &pooled_client_spec(&[]),
            pooled_client_bounds(),
        )
        .await
        .err()
        .assured("a MongoDB client names the address it connects to");
    assert!(
        refused.frames().any(|frame| matches!(
            frame.downcast_ref::<nervix_connector::EmitterOpenError>(),
            Some(nervix_connector::EmitterOpenError::InvalidConfiguration { .. })
        )),
        "the connector's refusal of the configuration stays typed beneath the lease: {refused:?}"
    );
    assert!(
        crate::runtime::emitter_publishing::EmitterConnectorState::refuses_configuration(&refused)
    );

    let unopened = context
        .lease_pooled_client::<nervix_connector_fake::FakePooledClient>(
            &pooled_client_spec(&[(nervix_connector_fake::REFUSE_OPEN, "")]),
            pooled_client_bounds(),
        )
        .await
        .err()
        .assured("the configuration scripts a refusal");
    assert!(
        !crate::runtime::emitter_publishing::EmitterConnectorState::refuses_configuration(
            &unopened
        ),
        "a pool that could not open without judging its configuration is opened again"
    );
}

/// What a drop does to the work an emitter gave up while the emitter reports it: the rows of a
/// buffered batch it offers to its error arms, and the staged rows its connector handed back for a
/// commit it gave up too.
#[cfg(not(feature = "shuttle"))]
mod given_up_work_and_a_drop {
    use nervix_connector::EmitterRecordAcknowledgementServices;
    use nervix_primitives::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::runtime::entity_drop::DiscardedWorkCounts;

    /// How many rows the given-up commit staged.
    const STAGED_ROWS: u64 = 3;

    /// How the emitter answered the acknowledgements of the commit it gave up, which its connector
    /// handed back as one handle.
    #[derive(Default)]
    struct CommitAnswers {
        acknowledged: AtomicUsize,
        rejected: AtomicUsize,
    }

    impl CommitAnswers {
        fn acknowledged(&self) -> usize {
            self.acknowledged.load(Ordering::Acquire)
        }

        fn rejected(&self) -> usize {
            self.rejected.load(Ordering::Acquire)
        }
    }

    /// The handle the connector handed back for the given-up commit, recording each answer.
    struct RecordedCommit(Arc<CommitAnswers>);

    impl EmitterRecordAcknowledgementServices for RecordedCommit {
        fn acknowledge(&self) {
            self.0.acknowledged.fetch_add(1, Ordering::AcqRel);
        }

        fn keep_alive(&self) {}

        fn reject(&self, _reason: String) {
            self.0.rejected.fetch_add(1, Ordering::AcqRel);
        }

        fn is_empty(&self) -> bool {
            false
        }
    }

    /// The state of an emitter that gave up `batch`, which it buffered, and a commit of
    /// [`STAGED_ROWS`] rows its connector staged, after an attempt that failed with no time left
    /// to retry: none of it was offered to the emitter's error arms yet. `answers` records how the
    /// commit's acknowledgements are answered.
    async fn state_after_giving_up(
        context: &EmitterConnectorContext,
        batch: RelayRecordBatch,
        answers: &Arc<CommitAnswers>,
    ) -> EmitterTaskState {
        let mut buffer = EmitterBatchBuffer::default();
        buffer.set_flush_policy(RuntimeFlushPolicy::Immediate {
            minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
        });
        buffer
            .retain_without_cadence(EmitterPublishBatch::from_batch(
                batch,
                Timestamp::from_unix_nanos(100),
            ))
            .assured("the test buffer has a flush policy");
        let mut give_up = EmitterGiveUp::new(Some(Duration::ZERO));
        give_up.record_failure(
            &mut buffer,
            &Report::new(EmitterRuntimeError::PublishBatch)
                .attach_printable("the destination refused the commit"),
        );
        give_up.collect(&mut buffer).await;
        give_up.collect_staged(
            Some(EmitterRecordAcknowledgements::new(RecordedCommit(
                Arc::clone(answers),
            ))),
            STAGED_ROWS,
        );
        EmitterTaskState::new(
            EmitterConnectorState::Unavailable {
                external_code: None,
                retry_open: None,
                reason: "the destination refused the commit".to_string(),
            },
            buffer,
            RuntimeReconnectBackoff::default(),
            give_up,
            context,
        )
    }

    /// What a drop reports when it released `records` records as done.
    fn undelivered(records: u64) -> DiscardedWorkCounts {
        let mut released = DiscardedWorkCounts::default();
        released.add(DiscardedWorkKind::UndeliveredRecords, records);
        released
    }

    /// Spends what is left of the running task's cooperative budget, so the task's next
    /// cooperative wait suspends it.
    fn spend_cooperative_budget(context: &mut std::task::Context<'_>) {
        // 300 polls exceed a native task's budget.
        let spent = (0..300).any(|_| {
            let mut unit = std::pin::pin!(nervix_primitives::task::consume_budget());
            unit.as_mut().poll(context).is_pending()
        });
        assert!(spent, "300 cooperative waits spend a task's whole budget");
    }

    /// A drop can arrive while the emitter reports the rows of a batch it gave up, after its
    /// connector handed back the staged rows of a commit it gave up too. The drop releases every
    /// given-up row as done once, the staged rows included, and counts them as undelivered, and
    /// the release that ends the dropped emitter finds none of them left.
    #[nervix_primitives::test]
    async fn a_drop_while_given_up_rows_are_reported_releases_the_given_up_commit_once() {
        let context = emitter_context();
        let routing = DomainRouting::new(DomainRoutingSnapshot::default());
        let mut routing = DomainRoutingCache::new(routing.shared());
        let output_metrics = output_metrics(&context);
        let node = ModelName::from(&context.emitter);
        let source_filters = HashMap::default();
        let drop_requested = CancellationToken::new();
        let mut batch_context = EmitterBatchContext {
            node_drop: NodeDrop::new(
                drop_requested.clone(),
                DiscardedWorkKind::UndeliveredRecords,
            ),
            ..batch_context(
                &context,
                &mut routing,
                &output_metrics,
                &node,
                &source_filters,
                &[],
            )
        };
        let HeldInput { batch, messages } = held_input(2);
        let answers = Arc::new(CommitAnswers::default());
        let mut state = state_after_giving_up(&context, batch, &answers).await;

        {
            let mut delivering =
                std::pin::pin!(state.deliver_given_up(&context, &mut batch_context));
            std::future::poll_fn(|poll_context| {
                spend_cooperative_budget(poll_context);
                assert!(
                    delivering.as_mut().poll(poll_context).is_pending(),
                    "the emitter waits while it reports the rows it gave up"
                );
                std::task::Poll::Ready(())
            })
            .await;
            drop_requested.cancel();
            assert!(
                delivering.await,
                "the emitter delivered what it gave up, as the drop releases it"
            );
        }

        assert_eq!(
            batch_context.node_drop.take_released(),
            undelivered(2 + STAGED_ROWS),
            "the drop counts both given-up rows and every staged row of the given-up commit once"
        );
        assert_eq!(
            state.give_up.release_as_done(),
            0,
            "the release that ends the dropped emitter finds nothing it gave up left"
        );
        assert_eq!(
            answers.acknowledged(),
            1,
            "the drop released the given-up commit as done once"
        );
        assert_eq!(
            answers.rejected(),
            0,
            "the drop won, so giving up failed nothing"
        );
        for (row, message) in messages.into_iter().enumerate() {
            assert_eq!(
                message.tracker.outstanding(),
                1,
                "row {row}: the emitter answered its own share once and no other holder's"
            );
            message.other_holder.ack_success();
            assert_eq!(
                message.completion.wait().await,
                AckOutcome::Ack,
                "row {row}: the source hears the row done"
            );
        }
    }

    /// When the emitter has reported everything it gave up before the drop arrives, giving up has
    /// won: the given-up rows and the staged rows of the given-up commit keep their failure, each
    /// answered once, and the drop that follows releases and counts none of them.
    #[nervix_primitives::test]
    async fn a_drop_after_given_up_rows_were_reported_keeps_the_given_up_commit_failed() {
        let context = emitter_context();
        let routing = DomainRouting::new(DomainRoutingSnapshot::default());
        let mut routing = DomainRoutingCache::new(routing.shared());
        let output_metrics = output_metrics(&context);
        let node = ModelName::from(&context.emitter);
        let source_filters = HashMap::default();
        let drop_requested = CancellationToken::new();
        let mut batch_context = EmitterBatchContext {
            node_drop: NodeDrop::new(
                drop_requested.clone(),
                DiscardedWorkKind::UndeliveredRecords,
            ),
            ..batch_context(
                &context,
                &mut routing,
                &output_metrics,
                &node,
                &source_filters,
                &[],
            )
        };
        let HeldInput { batch, messages } = held_input(2);
        let answers = Arc::new(CommitAnswers::default());
        let mut state = state_after_giving_up(&context, batch, &answers).await;

        assert!(
            state.deliver_given_up(&context, &mut batch_context).await,
            "the emitter delivered what it gave up"
        );
        drop_requested.cancel();

        assert_eq!(
            state.give_up.release_as_done(),
            0,
            "the release that ends the dropped emitter finds nothing it gave up left"
        );
        assert_eq!(
            batch_context.node_drop.take_released(),
            DiscardedWorkCounts::default(),
            "the drop counts nothing that giving up already answered"
        );
        assert_eq!(
            answers.rejected(),
            1,
            "giving up failed the given-up commit once"
        );
        assert_eq!(
            answers.acknowledged(),
            0,
            "the drop releases nothing giving up already failed"
        );
        for (row, message) in messages.into_iter().enumerate() {
            let AckOutcome::NoAck(_) = message.completion.wait().await else {
                panic!("row {row}: the given-up row fails, as no error arm handles it");
            };
        }
    }
}
