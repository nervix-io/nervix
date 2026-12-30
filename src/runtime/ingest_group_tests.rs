//! Ingest grouping and branch dispatch tests.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests for ingest grouping, typed structural failures, sidecar alignment,
//!   branch dispatch, and ownership-preserving error returns.
//! - **Depends on.** The runtime ingest grouping implementation and its test fixtures.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use ahash::HashMap;
use arrow_buffer::BooleanBuffer;
use nervix_connector::{IngestMetadataRow, NoIngestHeaders};
use nervix_execution::{CpuSemaphore, ExecutionError};
use nervix_models::{
    AckMode, CodecJaqFormat, CodecJaqTransformations, CodecWireFormat, CreateCodec, CreateSchema,
    CreateWireSchema, IngestorDeclaration, JsonType, ModelKind, ParseAsType,
    ResolvedCodecWireFormat, SchemaField, Timestamp, WireSchemaField,
};
use nervix_primitives::{
    sync::{Arc, StdArc},
    time::timeout,
};

use super::*;
use crate::{
    runtime::{
        branch_runtime::{BranchExecutionRuntime, BranchHandOver, ENFORCED_ROUTE_STOP},
        ingest_decoding::stopped_decoding,
        test_fixtures::{FilledCpuPlace, single_worker_executor},
    },
    runtime_ack::{AckOutcome, AckProgress, AckRootTracker, AckSet},
    runtime_schema::{
        DecodingStopped, RECORD_BUILDER_SETS_OPENED, RECORD_COLUMN_SETS_BUILT, RuntimeRecordBatch,
        RuntimeRecordMetadata, RuntimeValue, compile_codec, test_runtime_row,
    },
};

#[test]
fn client_batch_user_metadata_survives_row_selection_beside_original_payload_counts() {
    let capabilities = nervix_models::ClientProducerIngestor::CAPABILITIES;
    let projection = IngestMetadataProjection::reading_input(
        capabilities.metadata,
        ["user"],
        capabilities.payload,
        ["bytes", "rows"],
    )
    .assured("the client declaration includes the requested metadata and payload fields");
    let user = UserName::parse("alice").assured("a literal user name");
    let fields = ClientBatchMetadata {
        user: &user,
        payload_bytes: 4096,
    };
    let metadata = IngestFilterMapMetadata::client_batch(projection, &fields, 3)
        .assured("all rows carry the authenticated producer's identity");
    let selected = metadata
        .select(&BooleanBuffer::from(vec![false, true, true]))
        .assured("the selection has one entry per submitted row");
    let who = selected
        .field_column("user")
        .assured("selected row indices remain in bounds")
        .assured("the route requested the producer identity");
    let who = who
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .assured("the identity keeps its declared STRING type");
    assert_eq!(
        who.iter().collect::<Vec<_>>(),
        [Some("alice"), Some("alice")]
    );
    for (field, expected) in [("payload.bytes", 4096), ("payload.rows", 3)] {
        let column = selected
            .field_column(field)
            .assured("selected row indices remain in bounds")
            .assured("the route requested both original payload counts");
        let column = column
            .as_any()
            .downcast_ref::<arrow_array::UInt64Array>()
            .assured("payload counts keep their declared U64 type");
        assert_eq!(column.values().as_ref(), &[expected, expected]);
    }
}

/// The one-field schema the ingest-group decode tests below decode into.
fn grouped_event_schema() -> Arc<CompiledSchema> {
    Arc::new(compile_schema(&CreateSchema {
        labels: Default::default(),
        name: named("grouped_event"),
        fields: vec![SchemaField {
            name: named("user_id"),
            ty: ParseAsType::I64,
            optional: false,
            sensitive: false,
        }],
    }))
}

/// A JSON codec over the grouped event schema, for the ingest-group decode tests below.
fn grouped_event_codec() -> Arc<CompiledCodec> {
    let schema = grouped_event_schema();
    compile_codec(
        &CreateCodec {
            labels: Default::default(),
            name: named("grouped_event_codec"),
            wire_format: CodecWireFormat::Json {
                wire_schema: named("grouped_event_wire"),
            },
            schema: named("grouped_event"),
            encoding_rules: Vec::new(),
        },
        schema,
        ResolvedCodecWireFormat::Json(
            (&CreateWireSchema {
                labels: Default::default(),
                name: named("grouped_event_wire"),
                strictness: Default::default(),
                fields: vec![WireSchemaField {
                    name: named("user_id"),
                    ty: JsonType::Integer,
                    optional: false,
                }],
            })
                .into(),
        ),
    )
    .expect("the grouped event codec should compile")
}

/// A JSON codec over the grouped event schema whose ON INGESTION program is `program`.
fn unfolding_event_codec(program: &str) -> Arc<CompiledCodec> {
    let transformations = CodecJaqTransformations {
        on_ingestion: Some(program.to_string()),
        on_emitting: None,
        on_emitting_batch: None,
    };
    compile_codec(
        &CreateCodec {
            labels: Default::default(),
            name: named("unfolding_event_codec"),
            wire_format: CodecWireFormat::JaqNative {
                format: CodecJaqFormat::Json,
                transformations: transformations.clone(),
            },
            schema: named("grouped_event"),
            encoding_rules: Vec::new(),
        },
        grouped_event_schema(),
        ResolvedCodecWireFormat::JaqNative {
            format: CodecJaqFormat::Json,
            transformations: &transformations,
        },
    )
    .expect("the unfolding event codec should compile")
}

fn grouped_event_ingestor_metrics() -> MessageMetricsHandle {
    let ingestor: IngestorName = named("grouped_event_ingestor");
    RuntimeMetrics::default().resolve_global_node_message_metrics(
        &domain("default"),
        ModelKind::Ingestor,
        &ModelName::from(&ingestor),
        None,
        "received",
    )
}

/// Decodes `payloads` through `codec` into `collector`'s open group and answers every event of the
/// batch in order, up to `Finished`. Its group closes at 1,024 rows, more than any test below
/// decodes, so no group fills.
async fn decode_batch(
    runtime: &Runtime,
    collector: &mut IngestRouteCollector,
    codec: &Arc<CompiledCodec>,
    payloads: &[&[u8]],
) -> Vec<DecodeEvent> {
    decode_batch_keeping(
        runtime,
        collector,
        codec,
        payloads,
        RefusedPayloadBytes::Discard,
    )
    .await
}

/// Decodes `payloads` as [`decode_batch`] does, keeping the bytes of what the codec refuses as
/// `refused_bytes` says.
async fn decode_batch_keeping(
    runtime: &Runtime,
    collector: &mut IngestRouteCollector,
    codec: &Arc<CompiledCodec>,
    payloads: &[&[u8]],
    refused_bytes: RefusedPayloadBytes,
) -> Vec<DecodeEvent> {
    let batch = payloads.iter().map(|payload| BatchPayload::Lent(payload));
    let mut decoding = BatchDecoding::new(codec, batch, 1_024, refused_bytes);
    let mut events = Vec::new();
    loop {
        let event = decoding
            .next(runtime, runtime.executor(), collector)
            .await
            .expect("the test executor admits every job");
        let finished = matches!(event, DecodeEvent::Finished);
        events.push(event);
        if finished {
            return events;
        }
    }
}

/// The runs `events` holds, in order: the payload each came from and how many messages it holds.
fn decoded_runs(events: &[DecodeEvent]) -> Vec<(usize, usize)> {
    let mut runs = Vec::new();
    for event in events {
        if let DecodeEvent::Run { payload, messages } = event {
            runs.push((*payload, *messages));
        }
    }
    runs
}

/// The payloads `events` reports as failed, in order, with the codec's report of each.
fn failed_payloads(events: &[DecodeEvent]) -> Vec<(usize, &Report<CodecError>)> {
    let mut failed = Vec::new();
    for event in events {
        if let DecodeEvent::Failed {
            payload, report, ..
        } = event
        {
            failed.push((*payload, report));
        }
    }
    failed
}

/// The bytes `events` hands on with each failed payload, in order.
fn refused_bytes(events: &[DecodeEvent]) -> Vec<Option<bytes::Bytes>> {
    let mut refused = Vec::new();
    for event in events {
        if let DecodeEvent::Failed { bytes, .. } = event {
            refused.push(bytes.clone());
        }
    }
    refused
}

/// A batch that keeps refused bytes hands on, with each payload its codec refused, the bytes of
/// the value that failed: the one value of a payload read value by value, and every byte of one
/// its codec decodes whole. A batch that discards them hands on none.
#[nervix_primitives::test]
async fn a_batch_hands_on_the_bytes_of_the_value_its_codec_refused() {
    let runtime = Runtime::default();
    let new_collector = || {
        IngestRouteCollector::new(
            IngestMetadataProjection::none(),
            8,
            grouped_event_ingestor_metrics(),
            nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
        )
    };
    let lines: [&[u8]; 1] = [b"{\"user_id\":1}\n{\"user_id\":\"two\"}\n{\"user_id\":3}\n"];
    let whole: [&[u8]; 1] = [br#"{"user_id":"two"}"#];

    let mut collector = new_collector();
    let by_value = decode_batch_keeping(
        &runtime,
        &mut collector,
        &unfolding_event_codec("."),
        &lines,
        RefusedPayloadBytes::Keep,
    )
    .await;
    let mut collector = new_collector();
    let read_whole = decode_batch_keeping(
        &runtime,
        &mut collector,
        &grouped_event_codec(),
        &whole,
        RefusedPayloadBytes::Keep,
    )
    .await;
    let mut collector = new_collector();
    let discarded = decode_batch(
        &runtime,
        &mut collector,
        &unfolding_event_codec("."),
        &lines,
    )
    .await;

    assert_eq!(
        refused_bytes(&by_value),
        [Some(bytes::Bytes::from_static(br#"{"user_id":"two"}"#))]
    );
    assert_eq!(
        refused_bytes(&read_whole),
        [Some(bytes::Bytes::from_static(br#"{"user_id":"two"}"#))]
    );
    assert_eq!(refused_bytes(&discarded), [None]);
}

/// Accepts runs of messages, each with the ACK set beside it, as an ingestor accepts the runs its
/// batch decoded.
fn accept_runs(
    collector: &mut IngestRouteCollector,
    runs: Vec<(usize, AckSet)>,
) -> Result<(), String> {
    let headers = NoIngestHeaders;
    let no_metadata = nervix_connector::NoIngestMetadata(0);
    let mut accepted = Vec::new();
    for (messages, acks) in runs {
        accepted.push(IngestRun {
            metadata: IngestMetadataRow::headers(&headers, &no_metadata),
            acks,
            messages,
        });
    }
    collector
        .collect(IngestGroupContribution {
            handles: &IngestTaskHandles::detached(&domain("default"), &Executor::default()),
            domain: &domain("default"),
            ingestor: &named("grouped_event_ingestor"),
            timestamp_source: None,
            output_routes: &Arc::new(BoundIngestorRoutes {
                routes: Vec::new(),
                metadata: IngestMetadataProjection::none(),
            }),
            filter_where: None,
            runs: accepted,
            ingested_at: Timestamp::from_unix_nanos(1),
        })
        .map_err(|error| error.to_string())
}

fn two_ingest_rows() -> IngestGroupRows {
    let first = test_runtime_row([("value".to_string(), RuntimeValue::I64(1))]);
    let second = test_runtime_row([("value".to_string(), RuntimeValue::I64(2))]);
    let batch =
        RuntimeRecordBatch::from_rows(first.batch().schema(), [&first, &second].into_iter())
            .expect("test rows should form one ingest group");
    IngestGroupRows {
        batch: Arc::new(batch),
        record_metadata: RecordMetadataColumns::from_rows([
            RuntimeRecordMetadata::test(),
            RuntimeRecordMetadata::test(),
        ]),
        ingest_metadata: ingest_metadata_for_test(
            IngestMetadataProjection::none(),
            &[
                IngestMetadataRow::headers(
                    &NoIngestHeaders,
                    &nervix_connector::NoIngestMetadata(0),
                ),
                IngestMetadataRow::headers(
                    &NoIngestHeaders,
                    &nervix_connector::NoIngestMetadata(0),
                ),
            ],
        ),
        acks: vec![AckSet::empty(), AckSet::empty()],
    }
}

fn parametrized_input(tenant: &str, value: i64) -> RelayRecordBatch {
    let schema = test_schema(&[("tenant", ParseAsType::String), ("value", ParseAsType::I64)]);
    RelayRecordBatch::single(
        schema,
        string_branch_key("tenant", tenant),
        test_runtime_row([
            (
                "tenant".to_string(),
                RuntimeValue::String(tenant.to_string()),
            ),
            ("value".to_string(), RuntimeValue::I64(value)),
        ]),
        AckSet::empty(),
    )
    .expect("parametrized input fixture must match its compiled schema")
}

#[test]
fn routed_interleaved_keys_keep_the_two_a_records_in_one_branch_batch() {
    let mut collector = IngestRouteCollector::new(
        IngestMetadataProjection::none(),
        8,
        grouped_event_ingestor_metrics(),
        nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
    );
    let relay = named("events");
    for (tenant, value) in [("A", 1), ("B", 2), ("A", 3)] {
        collector.push(
            &relay,
            RelayMessage {
                key: string_branch_key("tenant", tenant),
                record: test_runtime_row([
                    (
                        "tenant".to_string(),
                        RuntimeValue::String(tenant.to_string()),
                    ),
                    ("value".to_string(), RuntimeValue::I64(value)),
                ]),
                acks: AckSet::empty(),
            },
        );
    }
    let runs = collector.drain_groups();
    assert_eq!(runs.len(), 2);
    assert!(runs.iter().all(|run| run.relay == relay));
    assert_eq!(runs[0].messages.len(), 2);
    assert_eq!(runs[0].messages[0].key, string_branch_key("tenant", "A"));
    assert_eq!(runs[0].messages[1].key, string_branch_key("tenant", "A"));
    assert_eq!(runs[1].messages.len(), 1);
    assert_eq!(runs[1].messages[0].key, string_branch_key("tenant", "B"));
}

#[test]
fn interleaved_output_relays_keep_a_consecutive_run_for_each_relay() {
    let mut collector = IngestRouteCollector::new(
        IngestMetadataProjection::none(),
        8,
        grouped_event_ingestor_metrics(),
        nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
    );
    for value in [1, 2] {
        for relay in ["first_events", "second_events"] {
            collector.push(
                &named(relay),
                RelayMessage {
                    key: string_branch_key("tenant", "A"),
                    record: test_runtime_row([
                        ("tenant".to_string(), RuntimeValue::String("A".to_string())),
                        ("value".to_string(), RuntimeValue::I64(value)),
                    ]),
                    acks: AckSet::empty(),
                },
            );
        }
    }
    let runs = collector.drain_groups();
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[0].relay, named("first_events"));
    assert_eq!(runs[1].relay, named("second_events"));
    assert!(runs.iter().all(|run| run.messages.len() == 2));
}

fn expect_failure<T, E>(result: Result<T, E>, reason: &str) -> E {
    match result {
        Ok(_) => panic!("{reason}"),
        Err(error) => error,
    }
}

/// A group of `n` messages must cost one set of Arrow columns, not `n` single-row batches and
/// a concatenation.
#[nervix_primitives::test]
async fn ingest_group_builds_one_record_column_set_for_all_of_its_messages() {
    let runtime = Runtime::default();
    let codec = grouped_event_codec();
    let mut collector = IngestRouteCollector::new(
        IngestMetadataProjection::none(),
        8,
        grouped_event_ingestor_metrics(),
        nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
    );

    RECORD_BUILDER_SETS_OPENED.with(|count| count.set(0));
    RECORD_COLUMN_SETS_BUILT.with(|count| count.set(0));

    for user_id in 0..3i64 {
        let payload = format!(r#"{{"user_id":{user_id}}}"#);
        let events = decode_batch(&runtime, &mut collector, &codec, &[payload.as_bytes()]).await;
        assert_eq!(decoded_runs(&events), [(0, 1)]);
        accept_runs(&mut collector, vec![(1, AckSet::empty())])
            .expect("each decoded payload should be accepted");
    }

    assert_eq!(
        RECORD_BUILDER_SETS_OPENED.with(std::cell::Cell::get),
        1,
        "a group must open exactly one record builder, not one per message"
    );
    assert_eq!(
        RECORD_COLUMN_SETS_BUILT.with(std::cell::Cell::get),
        0,
        "an open group must not build record columns before it closes"
    );

    let (_, rows) = collector
        .take_pending()
        .expect("the group must close")
        .expect("the group holds rows");

    assert_eq!(
        RECORD_COLUMN_SETS_BUILT.with(std::cell::Cell::get),
        1,
        "closing a group must build exactly one record column set"
    );
    assert_eq!(rows.len(), 3);
    for user_id in 0..3usize {
        assert_eq!(
            rows.batch
                .value(user_id, "user_id")
                .expect("the decoded column must be readable"),
            Some(RuntimeValue::I64(
                user_id.try_into().expect("a small test index fits i64")
            ))
        );
    }
}

/// The runs a batch decoded wait for their acceptance together: accepting fewer messages than the
/// group decoded is refused, and accepting all of them keeps every row in order.
#[nervix_primitives::test]
async fn ingest_group_accepts_exactly_the_runs_it_decoded() {
    let runtime = Runtime::default();
    let codec = grouped_event_codec();
    let mut collector = IngestRouteCollector::new(
        IngestMetadataProjection::none(),
        3,
        grouped_event_ingestor_metrics(),
        nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
    );
    let payloads: Vec<String> = (0..3i64)
        .map(|user_id| format!(r#"{{"user_id":{user_id}}}"#))
        .collect();
    let batch: Vec<&[u8]> = payloads.iter().map(String::as_bytes).collect();

    let events = decode_batch(&runtime, &mut collector, &codec, &batch).await;
    assert_eq!(decoded_runs(&events), [(0, 1), (1, 1), (2, 1)]);
    assert_eq!(collector.decoded_rows(), 3);

    let short = accept_runs(&mut collector, vec![(1, AckSet::empty())])
        .expect_err("a contribution that covers only part of the decoded rows is refused");
    assert!(
        short.contains("accepted runs of 1 messages, but only 3 decoded rows wait for acceptance"),
        "{short}"
    );
    assert_eq!(
        collector.decoded_rows(),
        0,
        "the refused rows are dropped from the group"
    );

    let events = decode_batch(&runtime, &mut collector, &codec, &batch).await;
    assert_eq!(decoded_runs(&events).len(), 3);
    accept_runs(
        &mut collector,
        vec![
            (1, AckSet::empty()),
            (1, AckSet::empty()),
            (1, AckSet::empty()),
        ],
    )
    .expect("the runs of every decoded row are accepted together");
    let (_, rows) = collector
        .take_pending()
        .expect("the group must close")
        .expect("the group holds rows");
    assert_eq!(rows.len(), 3);
    for user_id in 0..3usize {
        assert_eq!(
            rows.batch
                .value(user_id, "user_id")
                .expect("the decoded column must be readable"),
            Some(RuntimeValue::I64(
                user_id.try_into().expect("a small test index fits i64")
            ))
        );
    }
}

/// A payload the codec rejects stays attributable to its own message: the batch keeps decoding the
/// payloads after it, the group keeps their rows, and its records, metadata and ACKs stay
/// row-aligned.
#[nervix_primitives::test]
async fn a_batch_keeps_decoding_after_its_codec_refuses_a_payload() {
    let runtime = Runtime::default();
    let codec = grouped_event_codec();
    let mut collector = IngestRouteCollector::new(
        IngestMetadataProjection::none(),
        8,
        grouped_event_ingestor_metrics(),
        nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
    );
    let batch: [&[u8]; 3] = [
        br#"{"user_id":1}"#,
        br#"{"user_id":"two"}"#,
        br#"{"user_id":3}"#,
    ];

    let events = decode_batch(&runtime, &mut collector, &codec, &batch).await;

    assert_eq!(decoded_runs(&events), [(0, 1), (2, 1)]);
    let failed = failed_payloads(&events);
    assert_eq!(failed.len(), 1);
    let (payload, report) = failed[0];
    assert_eq!(payload, 1);
    assert!(
        matches!(
            report.current_context(),
            CodecError::ParseField { field, .. } if field == "user_id"
        ),
        "the refusal keeps the codec's report: {report:?}"
    );
    assert_eq!(
        collector.decoded_rows(),
        2,
        "the group holds the two payloads that decoded, waiting for their source to accept them"
    );
    accept_runs(
        &mut collector,
        vec![(1, AckSet::empty()), (1, AckSet::empty())],
    )
    .expect("the decoded runs are accepted");
    let (_, rows) = collector
        .take_pending()
        .expect("the group must close")
        .expect("the group holds rows");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows.acks.len(), 2);
    assert_eq!(rows.record_metadata.len(), 2);
    assert_eq!(
        rows.batch.value(0, "user_id").expect("readable"),
        Some(RuntimeValue::I64(1))
    );
    assert_eq!(
        rows.batch.value(1, "user_id").expect("readable"),
        Some(RuntimeValue::I64(3))
    );
}

/// A payload's decoding waits for a data-path permit instead of being refused, so a batch the node
/// cannot unfold now is decoded once a permit frees, and its codec's refusal of one payload stays
/// that payload's own.
#[nervix_primitives::test]
async fn a_batch_the_node_cannot_unfold_now_waits_for_a_data_path_permit() {
    let executor = single_worker_executor();
    let runtime = Runtime::with_executor(executor.clone());
    let filled = FilledCpuPlace::fill(&executor, CpuSemaphore::DataPath).await;
    let codec = unfolding_event_codec(".");
    let mut collector = IngestRouteCollector::new(
        IngestMetadataProjection::none(),
        8,
        grouped_event_ingestor_metrics(),
        nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
    );

    let decoding = nervix_primitives::task::spawn(async move {
        let batch: [&[u8]; 2] = [br#"{"user_id":"one"}"#, br#"{"user_id":2}"#];
        let events = decode_batch(&runtime, &mut collector, &codec, &batch).await;
        (collector, events)
    });
    // The first payload's piece is charged before its job asks the fully held semaphore for a
    // permit.
    timeout(Duration::from_secs(10), async {
        while executor.snapshot().data.total_bytes == 0 {
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("the batch's first job reaches the fully held data-path semaphore");
    assert!(
        !decoding.is_finished(),
        "the batch waits while every permit is held"
    );

    filled.release().await;
    let (collector, events) = timeout(Duration::from_secs(10), decoding)
        .await
        .expect("the batch decodes once a data-path permit frees")
        .expect("the decoding task does not panic");
    assert_eq!(decoded_runs(&events), [(1, 1)]);
    let failed = failed_payloads(&events);
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].0, 0);
    assert_eq!(collector.decoded_rows(), 1);
}

/// Every message a payload unfolds into takes the payload's metadata and a share of its ACK
/// set, so the source's acknowledgement waits for all of them.
#[nervix_primitives::test]
async fn ingest_group_gives_every_unfolded_message_its_payload_metadata_and_an_ack_share() {
    let runtime = Runtime::default();
    let codec = unfolding_event_codec(".[]");
    let mut collector = IngestRouteCollector::new(
        IngestMetadataProjection::none(),
        1,
        grouped_event_ingestor_metrics(),
        nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
    );
    let tracker = Arc::new(AckRootTracker::default());
    let (payload_acks, completion) = AckSet::tracked_root(tracker.clone());

    let events = decode_batch(
        &runtime,
        &mut collector,
        &codec,
        &[br#"[{"user_id":1},{"user_id":2},{"user_id":3}]"#],
    )
    .await;
    assert_eq!(decoded_runs(&events), [(0, 3)]);
    accept_runs(&mut collector, vec![(3, payload_acks)])
        .expect("the unfolded payload should be accepted");

    assert_eq!(
        collector.len(),
        3,
        "the group counts messages, not payloads"
    );
    let (_, rows) = collector
        .take_pending()
        .expect("the group must close")
        .expect("the group holds rows");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows.record_metadata.len(), 3);
    assert_eq!(rows.acks.len(), 3);
    assert!(
        rows.metadata_row(2).is_some(),
        "every unfolded message must carry the payload's ingest metadata"
    );
    for (row, user_id) in (1..=3i64).enumerate() {
        assert_eq!(
            rows.batch.value(row, "user_id").expect("readable"),
            Some(RuntimeValue::I64(user_id))
        );
    }

    rows.acks[0].ack_success();
    rows.acks[1].ack_success();
    assert_eq!(
        tracker.outstanding(),
        1,
        "the payload must stay outstanding until its last message is acknowledged"
    );
    rows.acks[2].ack_success();
    assert_eq!(
        timeout(Duration::from_secs(1), completion.wait())
            .await
            .expect("the payload acknowledgement should resolve"),
        AckOutcome::Ack
    );
}

/// A payload whose runs span several groups keeps its acknowledgement open until every message of
/// every run and its own share resolved: each run takes a share attached to the payload's root.
#[nervix_primitives::test]
async fn a_payload_root_resolves_once_every_run_and_its_own_share_did() {
    let tracker = Arc::new(AckRootTracker::default());
    let (root, completion) = AckSet::tracked_root(tracker.clone());
    let mut payload = PayloadRoot::new(root);
    let mut shares = Vec::new();
    payload.next_run(false).split_into(2, &mut shares);
    payload.next_run(false).split_into(1, &mut shares);
    for share in &shares {
        share.ack_success();
    }
    assert_eq!(
        tracker.outstanding(),
        1,
        "the payload stays outstanding until its own share resolves once it ended"
    );
    payload.into_root().ack_success();
    assert_eq!(
        timeout(Duration::from_secs(1), completion.wait())
            .await
            .expect("the payload acknowledgement should resolve"),
        AckOutcome::Ack
    );
}

/// A payload decoded whole, as a lookup line is, appends every message of every value of a
/// streaming codec, and fails at the first value it cannot read.
#[nervix_primitives::test]
async fn a_payload_decoded_whole_appends_every_value_or_fails_at_the_value_it_cannot_read() {
    let runtime = Runtime::default();
    let codec = unfolding_event_codec(".[]");
    let mut decoder = JsonDecoder::default();
    let mut builder = codec.schema().batch_builder(3);

    let decoded = decode_whole_payload(
        runtime.executor(),
        &codec,
        br#"[{"user_id":1},{"user_id":2}]
[{"user_id":3}]"#,
        &mut decoder,
        &mut builder,
    )
    .await;
    let Ok(messages) = decoded else {
        panic!("a well-formed payload decodes");
    };
    assert_eq!(messages, 3);
    assert_eq!(builder.rows(), 3);

    let failed = decode_whole_payload(
        runtime.executor(),
        &codec,
        br#"[{"user_id":4}]
[{"user_id":"#,
        &mut decoder,
        &mut builder,
    )
    .await;
    let Err(PayloadDecodeFailure::Codec(report)) = failed else {
        panic!("a payload with a malformed value fails at the codec");
    };
    let CodecError::Unfold { position, .. } = report.current_context() else {
        panic!("the failure places its cause in the payload: {report:?}");
    };
    assert_eq!(
        *position,
        crate::runtime_schema::UnfoldPosition::Input { input: 1 }
    );
}

/// A payload with more messages than its group has room for closes the group as soon as its
/// messages fill it, and goes on into the next one while the rest of it is read.
/// A collector for the decoding tests below, whose group no test fills.
fn decoding_collector() -> IngestRouteCollector {
    IngestRouteCollector::new(
        IngestMetadataProjection::none(),
        8,
        grouped_event_ingestor_metrics(),
        nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
    )
}

/// A schemaful payload's decoding is new work from a source: while Data has no room it waits in
/// line, holding nothing, and the payload is decoded once room returns.
#[nervix_primitives::test]
async fn a_schemaful_payload_waits_for_room_in_data_before_it_is_decoded() {
    let runtime = Runtime::default();
    let held =
        crate::runtime::fill_room_for(runtime.executor(), nervix_execution::DataKind::Source);
    let codec = grouped_event_codec();
    let payload: &[u8] = br#"{"user_id":1}"#;
    let mut collector = decoding_collector();
    let mut decoding = BatchDecoding::new(
        &codec,
        [BatchPayload::Lent(payload)],
        1_024,
        RefusedPayloadBytes::Discard,
    );

    let mut next = Box::pin(decoding.next(&runtime, runtime.executor(), &mut collector));
    assert!(
        futures_util::poll!(next.as_mut()).is_pending(),
        "a source's payload waits while Data has no room"
    );
    assert_eq!(
        runtime
            .executor()
            .data_memory()
            .waiting_of(nervix_execution::DataKind::Source),
        1
    );
    drop(held);
    let event = next.await.expect("the test executor admits every job");

    assert!(
        matches!(
            event,
            DecodeEvent::Run {
                payload: 0,
                messages: 1
            }
        ),
        "{event:?}"
    );
}

/// A payload the node already admitted, whose room its caller holds, such as an endpoint
/// request's body, decodes as accepted work: on a node whose Data is full it takes the Completion
/// Extra instead of waiting behind sources for room while it holds its own.
#[nervix_primitives::test]
async fn an_admitted_payload_decodes_within_the_completion_extra_when_data_is_full() {
    let runtime = Runtime::default();
    let held =
        crate::runtime::fill_room_for(runtime.executor(), nervix_execution::DataKind::Source);
    let codec = grouped_event_codec();
    let payload: &[u8] = br#"{"user_id":1}"#;
    let mut collector = decoding_collector();
    let mut decoding = BatchDecoding::new(
        &codec,
        [BatchPayload::Lent(payload)],
        1_024,
        RefusedPayloadBytes::Discard,
    )
    .reserving_as(nervix_execution::DataKind::Completion);

    let event = decoding
        .next(&runtime, runtime.executor(), &mut collector)
        .await
        .expect("the test executor admits every job");

    assert!(
        matches!(
            event,
            DecodeEvent::Run {
                payload: 0,
                messages: 1
            }
        ),
        "{event:?}"
    );
    let memory = runtime.executor().data_memory();
    assert_eq!(
        memory.extra_grants_of(nervix_execution::DataExtra::Completion),
        1
    );
    assert_eq!(memory.waits_of(nervix_execution::DataKind::Completion), 0);
    drop(held);
}

/// A schemaful payload larger than all of Data could never be decoded, so it is refused at once as
/// a value its codec cannot hold, as an unfolding refuses one.
#[nervix_primitives::test]
async fn a_schemaful_payload_larger_than_data_is_refused_as_beyond_memory() {
    let executor = Executor::new(nervix_execution::ExecutionConfig {
        data: nervix_execution::DataLimits {
            data: ubyte::ByteUnit::Kibibyte(64),
            ..nervix_execution::ExecutionConfig::default().data
        },
        limits: nervix_execution::OperationLimits {
            relay_encoded_bytes: ubyte::ByteUnit::Kibibyte(4),
            relay_decoded_bytes: ubyte::ByteUnit::Kibibyte(4),
            relay_scratch_bytes: ubyte::ByteUnit::Kibibyte(4),
            ..nervix_execution::OperationLimits::default()
        },
        ..nervix_execution::ExecutionConfig::default()
    })
    .assured("a Data that holds two small relay operations is consistent");
    let runtime = Runtime::with_executor(executor);
    let mut payload = br#"{"user_id":1}"#.to_vec();
    payload.resize(80 * 1024, b' ');
    let mut collector = decoding_collector();

    let events = decode_batch(
        &runtime,
        &mut collector,
        &grouped_event_codec(),
        &[&payload],
    )
    .await;

    let failed = failed_payloads(&events);
    assert_eq!(failed.len(), 1, "{events:?}");
    assert_eq!(failed[0].0, 0);
    assert!(
        matches!(
            failed[0].1.current_context(),
            CodecError::ValueExceedsMemory { .. }
        ),
        "{:?}",
        failed[0].1
    );
    assert!(decoded_runs(&events).is_empty());
    assert_eq!(runtime.executor().data_memory().total_bytes, 0);
}

#[nervix_primitives::test]
async fn a_payload_that_fills_its_group_goes_on_into_the_next_one() {
    let runtime = Runtime::default();
    let codec = unfolding_event_codec(".[]");
    let mut collector = IngestRouteCollector::new(
        IngestMetadataProjection::none(),
        2,
        grouped_event_ingestor_metrics(),
        nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
    );
    let payload = br#"[{"user_id":1},{"user_id":2}]
[{"user_id":3},{"user_id":4}]
[{"user_id":5}]"#;
    let mut decoding = BatchDecoding::new(
        &codec,
        [BatchPayload::Lent(payload.as_slice())],
        2,
        RefusedPayloadBytes::Discard,
    );
    let mut groups = Vec::new();
    let mut runs = Vec::new();
    loop {
        let event = decoding
            .next(&runtime, runtime.executor(), &mut collector)
            .await
            .expect("the test executor admits every job");
        match event {
            DecodeEvent::Run { messages, .. } => runs.push((messages, AckSet::empty())),
            DecodeEvent::Ended { .. } => {}
            DecodeEvent::Failed { report, .. } => panic!("the payload is well formed: {report:?}"),
            DecodeEvent::GroupFull | DecodeEvent::Finished => {
                let finished = matches!(event, DecodeEvent::Finished);
                accept_runs(&mut collector, std::mem::take(&mut runs))
                    .expect("the decoded runs are accepted");
                let (_, rows) = collector
                    .take_pending()
                    .expect("the group must close")
                    .expect("the group holds rows");
                let mut user_ids = Vec::new();
                for row in 0..rows.len() {
                    user_ids.push(rows.batch.value(row, "user_id").expect("readable"));
                }
                groups.push(user_ids);
                if finished {
                    break;
                }
            }
        }
    }
    let id = |user_id| Some(RuntimeValue::I64(user_id));
    assert_eq!(
        groups,
        [vec![id(1), id(2)], vec![id(3), id(4)], vec![id(5)]],
        "each group closes at its bound of two rows while the payload goes on"
    );
}

/// A payload that decodes into no message leaves no run: it neither opens the group nor schedules
/// its idle close, and its source acknowledges it as soon as it was read.
#[nervix_primitives::test]
async fn a_payload_that_unfolds_into_no_messages_leaves_no_run() {
    let runtime = Runtime::default();
    let codec = unfolding_event_codec(".[] | select(.keep)");
    let mut collector = IngestRouteCollector::new(
        IngestMetadataProjection::none(),
        1,
        grouped_event_ingestor_metrics(),
        nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
    );

    let events = decode_batch(
        &runtime,
        &mut collector,
        &codec,
        &[br#"[{"user_id":1,"keep":false}]"#],
    )
    .await;

    assert!(decoded_runs(&events).is_empty());
    assert!(matches!(events[0], DecodeEvent::Ended { payload: 0 }));
    accept_runs(&mut collector, Vec::new()).expect("no run is accepted");
    assert!(collector.is_empty());
    assert!(collector.next_flush().is_none());
    assert!(
        collector
            .take_pending()
            .expect("the empty group must close")
            .is_none()
    );
}

/// A payload that fails part-way through unfolding keeps the messages before the failure, and the
/// group keeps the messages of the payloads around it.
#[nervix_primitives::test]
async fn ingest_group_keeps_the_messages_before_a_failure_part_way_through_a_payload() {
    let runtime = Runtime::default();
    let codec = unfolding_event_codec(".[]");
    let mut collector = IngestRouteCollector::new(
        IngestMetadataProjection::none(),
        8,
        grouped_event_ingestor_metrics(),
        nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
    );
    let batch: [&[u8]; 3] = [
        br#"[{"user_id":1}]"#,
        br#"[{"user_id":2},{"user_id":"confidential"}]"#,
        br#"[{"user_id":3},{"user_id":4}]"#,
    ];

    let events = decode_batch(&runtime, &mut collector, &codec, &batch).await;

    assert_eq!(decoded_runs(&events), [(0, 1), (1, 1), (2, 2)]);
    let failed = failed_payloads(&events);
    assert_eq!(failed.len(), 1);
    let (payload, report) = failed[0];
    assert_eq!(payload, 1);
    let message = format!("{report:#}");
    assert!(message.contains("(input value 0, output 1)"), "{message}");
    assert!(!message.contains("confidential"), "{message}");
    assert!(
        events.iter().any(|event| matches!(
            event,
            DecodeEvent::Failed {
                payload: 1,
                ran: true,
                ..
            }
        )),
        "the failed payload's message before the failure was decoded"
    );

    accept_runs(
        &mut collector,
        vec![
            (1, AckSet::empty()),
            (1, AckSet::empty()),
            (2, AckSet::empty()),
        ],
    )
    .expect("the decoded runs are accepted");
    let (_, rows) = collector
        .take_pending()
        .expect("the group must close")
        .expect("the group holds rows");
    assert_eq!(rows.len(), 4);
    assert_eq!(rows.acks.len(), 4);
    for (row, user_id) in [1i64, 2, 3, 4].into_iter().enumerate() {
        assert_eq!(
            rows.batch.value(row, "user_id").expect("readable"),
            Some(RuntimeValue::I64(user_id))
        );
    }
}

/// A payload rejected before its first message in an otherwise empty group releases the rows it
/// abandoned instead of keeping them allocated until a message arrives.
#[nervix_primitives::test]
async fn ingest_group_releases_the_rows_a_rejected_payload_abandoned_in_an_empty_group() {
    let runtime = Runtime::default();
    let codec = unfolding_event_codec(".[]");
    let mut collector = IngestRouteCollector::new(
        IngestMetadataProjection::none(),
        8,
        grouped_event_ingestor_metrics(),
        nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
    );

    let events = decode_batch(
        &runtime,
        &mut collector,
        &codec,
        &[br#"[{"user_id":"one"},{"user_id":2}]"#],
    )
    .await;

    let failed = failed_payloads(&events);
    assert_eq!(failed.len(), 1);
    assert!(
        matches!(failed[0].1.current_context(), CodecError::Unfold { .. }),
        "the rejection must place its cause in the unfolding payload: {:?}",
        failed[0].1
    );
    assert!(decoded_runs(&events).is_empty());
    assert!(
        collector.pending.records.is_none(),
        "an empty group must drop the builder a rejected payload abandoned rows in"
    );
}

#[test]
fn ingest_group_rows_share_the_group_batch_allocation() {
    let rows = two_ingest_rows();

    let first = rows.row(0).expect("first row should exist");
    let second = rows.row(1).expect("second row should exist");

    assert!(
        Arc::ptr_eq(first.batch(), second.batch()),
        "row views from one ingest group must retain the same batch allocation"
    );
}

#[test]
fn pending_ingest_group_accepts_exactly_the_rows_it_decoded() {
    let headers = NoIngestHeaders;
    let no_metadata = nervix_connector::NoIngestMetadata(0);
    let ingested_at = Timestamp::from_unix_nanos(1);
    let mut pending = PendingIngestGroup::new(IngestMetadataProjection::none(), 1);

    let undecoded = expect_failure(
        pending.accept_runs(
            vec![IngestRun {
                metadata: IngestMetadataRow::headers(&headers, &no_metadata),
                acks: AckSet::empty(),
                messages: 1,
            }],
            ingested_at,
        ),
        "a run cannot accept a message that was not decoded",
    );
    assert!(matches!(
        undecoded.current_context(),
        IngestGroupError::UnacceptedRowCount {
            accepted: 1,
            decoded: 0,
        }
    ));
}

#[test]
fn pending_ingest_group_reports_structural_close_errors() {
    let mut timestamp_mismatch = PendingIngestGroup::new(IngestMetadataProjection::none(), 1);
    timestamp_mismatch.acks.push(AckSet::empty());
    let timestamp_error = expect_failure(
        timestamp_mismatch.into_rows(),
        "ACKs and ingestion timestamps must remain aligned",
    );
    assert!(matches!(
        timestamp_error.current_context(),
        IngestGroupError::TimestampCount {
            ack_sets: 1,
            ingest_timestamps: 0,
        }
    ));

    let missing_metadata = expect_failure(
        PendingIngestGroup::new(IngestMetadataProjection::none(), 1).into_rows(),
        "a closed group must have opened metadata builders",
    );
    assert!(matches!(
        missing_metadata.current_context(),
        IngestGroupError::MissingMetadataBuilders
    ));

    let mut missing_records = PendingIngestGroup::new(IngestMetadataProjection::none(), 1);
    missing_records.metadata = Some(IngestMetadataBuilders::new(
        IngestMetadataProjection::none(),
        1,
    ));
    let missing_record_error = expect_failure(
        missing_records.into_rows(),
        "a closed group must have opened a record builder",
    );
    assert!(matches!(
        missing_record_error.current_context(),
        IngestGroupError::MissingRecordBuilder
    ));

    let mut metadata_mismatch = PendingIngestGroup::new(IngestMetadataProjection::none(), 1);
    let mut metadata = IngestMetadataBuilders::new(IngestMetadataProjection::none(), 1);
    metadata
        .append(
            &IngestMetadataRow::headers(&NoIngestHeaders, &nervix_connector::NoIngestMetadata(0)),
            None,
        )
        .expect("the headers fixture must append");
    metadata_mismatch.metadata = Some(metadata);
    let metadata_error = expect_failure(
        metadata_mismatch.into_rows(),
        "metadata rows must match accepted record count",
    );
    assert!(matches!(
        metadata_error.current_context(),
        IngestGroupError::MetadataRowCount {
            records: 0,
            metadata_rows: 1,
        }
    ));

    let mut decoded_mismatch = PendingIngestGroup::new(IngestMetadataProjection::none(), 1);
    let mut metadata = IngestMetadataBuilders::new(IngestMetadataProjection::none(), 1);
    metadata
        .append(
            &IngestMetadataRow::headers(&NoIngestHeaders, &nervix_connector::NoIngestMetadata(0)),
            None,
        )
        .expect("the headers fixture must append");
    decoded_mismatch.metadata = Some(metadata);
    decoded_mismatch.records = Some(grouped_event_schema().batch_builder(1));
    decoded_mismatch.acks.push(AckSet::empty());
    decoded_mismatch
        .ingested_at
        .push(Timestamp::from_unix_nanos(1));
    let decoded_error = expect_failure(
        decoded_mismatch.into_rows(),
        "decoded Arrow rows must match accepted record count",
    );
    assert!(matches!(
        decoded_error.current_context(),
        IngestGroupError::DecodedRowCount {
            records: 1,
            decoded_rows: 0,
        }
    ));
}

#[test]
fn ingest_group_rows_validate_views_and_selection_alignment() {
    let out_of_bounds = expect_failure(
        two_ingest_rows().row(2),
        "a row view must address existing metadata",
    );
    assert!(matches!(
        out_of_bounds.current_context(),
        IngestGroupError::RecordMetadataRowOutOfBounds {
            row: 2,
            record_metadata_rows: 2,
        }
    ));

    let mut misaligned = two_ingest_rows();
    misaligned.record_metadata = RecordMetadataColumns::from_rows([RuntimeRecordMetadata::test()]);
    let alignment_error = expect_failure(
        misaligned.select(&BooleanBuffer::collect_bool(2, |row| row == 0)),
        "selection must reject misaligned sidecars",
    );
    assert!(matches!(
        alignment_error.current_context(),
        IngestGroupError::RowCount {
            arrow_rows: 2,
            record_metadata_rows: 1,
            ingest_metadata_rows: 2,
            ack_sets: 2,
        }
    ));

    let selection_error = expect_failure(
        two_ingest_rows().select(&BooleanBuffer::new_set(1)),
        "selection length must match the ingest group",
    );
    assert!(matches!(
        selection_error.current_context(),
        IngestGroupError::SelectionLengthMismatch {
            expected: 2,
            found: 1,
        }
    ));

    let selected = two_ingest_rows()
        .select(&BooleanBuffer::collect_bool(2, |row| row == 1))
        .expect("a row-aligned selection must succeed");
    assert_eq!(selected.len(), 1);
    assert_eq!(selected.record_metadata.len(), 1);
    assert_eq!(selected.ingest_metadata.len(), 1);
    assert_eq!(selected.acks.len(), 1);
    assert_eq!(
        selected.batch.value(0, "value").expect("readable value"),
        Some(RuntimeValue::I64(2))
    );

    let unchanged = two_ingest_rows();
    let original_batch = unchanged.batch.clone();
    let unchanged = unchanged
        .select(&BooleanBuffer::new_set(2))
        .expect("an all-true bitmap keeps the whole group");
    assert!(Arc::ptr_eq(&original_batch, &unchanged.batch));
}

#[nervix_primitives::test]
async fn ingest_route_collector_reports_identity_and_unaccepted_rows() {
    let runtime = Runtime::default();
    let codec = grouped_event_codec();
    let mut unaccepted = IngestRouteCollector::new(
        IngestMetadataProjection::none(),
        1,
        grouped_event_ingestor_metrics(),
        nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
    );
    decode_batch(&runtime, &mut unaccepted, &codec, &[br#"{"user_id":1}"#]).await;
    let unaccepted_error = expect_failure(
        unaccepted.take_pending(),
        "decoded rows must be accepted before the group closes",
    );
    assert!(matches!(
        unaccepted_error.current_context(),
        IngestGroupError::UnacceptedRows { rows: 1 }
    ));
    assert_eq!(unaccepted.decoded_rows(), 0);

    let mut collector = IngestRouteCollector::new(
        IngestMetadataProjection::none(),
        2,
        grouped_event_ingestor_metrics(),
        nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
    );
    decode_batch(&runtime, &mut collector, &codec, &[br#"{"user_id":1}"#]).await;
    accept_runs(&mut collector, vec![(1, AckSet::empty())])
        .expect("the first fixture payload must be accepted");
    decode_batch(&runtime, &mut collector, &codec, &[br#"{"user_id":2}"#]).await;

    let other_domain = domain("other");
    let ingestor: IngestorName = named("grouped_event_ingestor");
    let routes = Arc::new(BoundIngestorRoutes {
        routes: Vec::new(),
        metadata: IngestMetadataProjection::none(),
    });
    let headers = NoIngestHeaders;
    let no_metadata = nervix_connector::NoIngestMetadata(0);
    let identity_error = expect_failure(
        collector.collect(IngestGroupContribution {
            handles: &IngestTaskHandles::detached(&domain("default"), &Executor::default()),
            domain: &other_domain,
            ingestor: &ingestor,
            timestamp_source: None,
            output_routes: &routes,
            filter_where: None,
            runs: vec![IngestRun {
                metadata: IngestMetadataRow::headers(&headers, &no_metadata),
                acks: AckSet::empty(),
                messages: 1,
            }],
            ingested_at: Timestamp::from_unix_nanos(2),
        }),
        "one collector cannot mix source identities",
    );
    match identity_error.current_context() {
        IngestGroupError::CollectorIdentity {
            existing_domain,
            existing_ingestor,
            received_domain,
            received_ingestor,
        } => {
            assert_eq!(existing_domain.as_str(), "default");
            assert_eq!(existing_ingestor.as_str(), "grouped_event_ingestor");
            assert_eq!(received_domain.as_str(), "other");
            assert_eq!(received_ingestor.as_str(), "grouped_event_ingestor");
        }
        other => panic!("unexpected collector error: {other}"),
    }
    assert_eq!(
        collector.decoded_rows(),
        1,
        "the refused rows are dropped and the accepted row stays"
    );
}

#[nervix_primitives::test]
async fn ingest_collector_flush_reports_missing_route_dependencies() {
    let runtime = Runtime::default();
    let test_domain = domain("default");
    install_unpaced_test_domain(&runtime, &test_domain);
    let ingestor: IngestorName = named("grouped_event_ingestor");
    let relay: RelayName = named("grouped_events");
    let senders = HashMap::default();
    let message = || RelayMessage {
        key: None,
        record: test_runtime_row([("user_id".to_string(), RuntimeValue::I64(1))]),
        acks: AckSet::empty(),
    };

    let mut missing_schema_collector = IngestRouteCollector::new(
        IngestMetadataProjection::none(),
        1,
        grouped_event_ingestor_metrics(),
        nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
    );
    missing_schema_collector.push(&relay, message());
    let missing_schema = expect_failure(
        runtime
            .flush_ingest_collector(
                &test_domain,
                &ingestor,
                &senders,
                &mut missing_schema_collector,
            )
            .await,
        "a routed ingest batch requires its relay schema",
    );
    assert!(matches!(
        missing_schema.current_context(),
        IngestGroupError::RelaySchemaMissing { domain, relay: missing }
            if domain == &test_domain && missing == &relay
    ));

    runtime
        .inner
        .domain_routings
        .get(&test_domain)
        .expect("the test domain routing must remain installed")
        .store(StdArc::new(DomainRoutingSnapshot {
            relay_schemas: [(relay.clone(), grouped_event_schema())]
                .into_iter()
                .collect(),
            ..DomainRoutingSnapshot::default()
        }));
    let mut missing_entrypoint_collector = IngestRouteCollector::new(
        IngestMetadataProjection::none(),
        1,
        grouped_event_ingestor_metrics(),
        nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
    );
    missing_entrypoint_collector.push(&relay, message());
    let missing_entrypoint = expect_failure(
        runtime
            .flush_ingest_collector(
                &test_domain,
                &ingestor,
                &senders,
                &mut missing_entrypoint_collector,
            )
            .await,
        "a routed ingest batch requires its branch entrypoint",
    );
    assert!(matches!(
        missing_entrypoint.current_context(),
        IngestGroupError::BranchEntrypointMissing {
            ingestor: missing_ingestor,
            relay: missing_relay,
        } if missing_ingestor == &ingestor && missing_relay == &relay
    ));
}

/// A flush whose open group cannot execute hands on the rows the collector had routed before it, and
/// returns that group's failure. Taking the group ended its idle close, so no later flush would be
/// due for those rows, and a stop would wait for them for good.
#[nervix_primitives::test]
async fn ingest_collector_flush_hands_on_what_it_routed_before_its_open_group_failed() {
    let runtime = Runtime::default();
    let test_domain = domain("default");
    install_unpaced_test_domain(&runtime, &test_domain);
    let ingestor: IngestorName = named("grouped_event_ingestor");
    let relay: RelayName = named("grouped_events");
    runtime
        .inner
        .domain_routings
        .get(&test_domain)
        .expect("the test domain routing must remain installed")
        .store(StdArc::new(DomainRoutingSnapshot {
            relay_schemas: [(relay.clone(), grouped_event_schema())]
                .into_iter()
                .collect(),
            ..DomainRoutingSnapshot::default()
        }));
    let (entrypoint, mut handed_on) = mpsc::channel(1);
    let mut senders = HashMap::default();
    senders.insert(relay.clone(), entrypoint);
    let mut collector = IngestRouteCollector::new(
        IngestMetadataProjection::none(),
        8,
        grouped_event_ingestor_metrics(),
        nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
    );
    let counters = Arc::new(NodeQuiesceCounters::default());

    // One row is routed, a second one waits decoded in the open group, and the input counts.
    collector.push(
        &relay,
        RelayMessage {
            key: None,
            record: test_runtime_row([("user_id".to_string(), RuntimeValue::I64(1))]),
            acks: AckSet::empty(),
        },
    );
    let events = decode_batch(
        &runtime,
        &mut collector,
        &grouped_event_codec(),
        &[br#"{"user_id":2}"#],
    )
    .await;
    assert_eq!(decoded_runs(&events), [(0, 1)]);
    let handles = runtime
        .ingest_task_handles(&test_domain, &ingestor, nervix_models::Unit::SINGLE)
        .expect("a running domain hands an ingestor its clock");
    collector
        .collect(IngestGroupContribution {
            handles: &handles,
            domain: &test_domain,
            ingestor: &ingestor,
            timestamp_source: None,
            output_routes: &Arc::new(BoundIngestorRoutes {
                routes: Vec::new(),
                metadata: IngestMetadataProjection::none(),
            }),
            filter_where: None,
            runs: vec![IngestRun {
                metadata: IngestMetadataRow::headers(
                    &NoIngestHeaders,
                    &nervix_connector::NoIngestMetadata(0),
                ),
                acks: AckSet::empty(),
                messages: 1,
            }],
            ingested_at: Timestamp::from_unix_nanos(1),
        })
        .expect("the decoded run is accepted");
    collector.count_until_flushed(NodeQuiesceWorkGuard::begin(counters.clone()));
    assert_eq!(counters.admitted_work(), 1);

    // The domain's clock ends before the flush, so the open group has no time to execute at.
    runtime
        .domain_clock_lifecycle(&test_domain)
        .expect("the installed domain keeps its clock")
        .stop(unpaced_domain_state(test_domain.as_str()).start_version);
    let failure = expect_failure(
        runtime
            .flush_ingest_collector(&test_domain, &ingestor, &senders, &mut collector)
            .await,
        "the open group needs its domain's time to execute",
    );

    assert!(
        matches!(
            failure.current_context(),
            IngestGroupError::IngestionTime { .. }
        ),
        "{failure:?}"
    );
    let routed = handed_on
        .try_recv()
        .expect("the row routed before the failure goes on to its relay");
    assert_eq!(routed.batch.batch().num_rows(), 1);
    assert_eq!(
        routed.batch.value(0, "user_id").expect("readable"),
        Some(RuntimeValue::I64(1))
    );
    assert!(collector.is_empty());
    assert_eq!(
        counters.admitted_work(),
        0,
        "nothing the input brought in waits here any more"
    );
}

#[test]
fn parametrized_entrypoint_batch_reports_structural_input_errors() {
    let empty = expect_failure(
        EntrypointDispatchBatch::from_inputs(Vec::new()),
        "a branch input batch needs at least one input",
    );
    assert!(empty.preserved.is_empty());
    assert!(matches!(
        empty.error.current_context(),
        IngestGroupError::EmptyBranchInputs
    ));

    let mut malformed = parametrized_input("acme", 1);
    malformed.keys.clear();
    let misaligned = expect_failure(
        EntrypointDispatchBatch::from_inputs(vec![malformed]),
        "branch input sidecars must stay aligned",
    );
    assert_eq!(misaligned.preserved.len(), 1);
    assert!(matches!(
        misaligned.error.current_context(),
        IngestGroupError::BranchInputRowCount {
            arrow_rows: 1,
            metadata_rows: 1,
            branch_keys: 0,
            ack_sets: 1,
        }
    ));

    let other_schema = test_schema(&[("other_value", ParseAsType::U64)]);
    let other = RelayRecordBatch::single(
        other_schema,
        None,
        test_runtime_row([("other_value".to_string(), RuntimeValue::U64(2))]),
        AckSet::empty(),
    )
    .expect("the second fixture must match its own schema");
    let schema_mismatch = expect_failure(
        EntrypointDispatchBatch::from_inputs(vec![parametrized_input("acme", 1), other]),
        "branch inputs with different schemas cannot concatenate",
    );
    assert_eq!(schema_mismatch.preserved.len(), 2);
    assert!(matches!(
        schema_mismatch.error.current_context(),
        IngestGroupError::RuntimeSchema {
            operation: IngestGroupRecordOperation::ConcatenateBranchInputs,
        }
    ));
    assert!(
        schema_mismatch
            .error
            .contains::<crate::runtime_schema::RuntimeSchemaError>()
    );
}

#[nervix_primitives::test]
async fn parametrized_entrypoint_batch_groups_and_filters_each_branch() {
    let mut batch = EntrypointDispatchBatch::from_inputs(vec![
        parametrized_input("acme", 1),
        parametrized_input("beta", 2),
        parametrized_input("acme", 3),
    ])
    .expect("compatible branch inputs must concatenate");
    let selections = batch
        .branch_selections()
        .expect("aligned branch inputs must produce a plan");
    assert_eq!(selections.len(), 2);
    assert_eq!(selections[0].rows, [0, 2]);
    assert_eq!(selections[1].rows, [1]);

    let acme = batch
        .filter_branch(selections[0].clone(), BranchAckBoundary::Preserve)
        .expect("a valid branch selection must filter the batch");
    assert_eq!(acme.message_count(), 2);
    assert_eq!(
        acme.batch.value(0, "value").expect("readable value"),
        Some(RuntimeValue::I64(1))
    );
    assert_eq!(
        acme.batch.value(1, "value").expect("readable value"),
        Some(RuntimeValue::I64(3))
    );

    let invalid_selection = RoutedBranchSelection {
        key: string_branch_key("tenant", "beta"),
        rows: vec![1, 3],
    };
    let (other_acks, other_completion) = AckSet::root();
    let (failed_acks, failed_completion) = AckSet::root();
    batch.acks[0] = other_acks.clone();
    batch.acks[1] = failed_acks;
    let invalid = expect_failure(
        batch.filter_branch(
            invalid_selection,
            BranchAckBoundary::Reingestor(AckMode::Attached),
        ),
        "a branch selection cannot address a missing row",
    );
    assert!(matches!(
        invalid.error.current_context(),
        IngestGroupError::BranchSelectionRowOutOfBounds {
            row: 3,
            batch_rows: 3,
        }
    ));
    for acks in invalid.preserved {
        acks.no_ack("the selected branch failed");
    }
    other_acks.ack_success();
    assert_eq!(other_completion.wait().await, AckOutcome::Ack);
    assert_eq!(
        failed_completion.wait().await,
        AckOutcome::NoAck("the selected branch failed".into())
    );

    let mut contiguous = EntrypointDispatchBatch::from_inputs(vec![
        parametrized_input("acme", 1),
        parametrized_input("beta", 2),
    ])
    .expect("compatible branch inputs must concatenate");
    let (other_acks, other_completion) = AckSet::root();
    let (failed_acks, failed_completion) = AckSet::root();
    contiguous.acks[0] = other_acks.clone();
    contiguous.acks[1] = failed_acks;
    let invalid = expect_failure(
        contiguous.filter_branch(
            RoutedBranchSelection {
                key: string_branch_key("tenant", "beta"),
                rows: vec![1, 2],
            },
            BranchAckBoundary::Reingestor(AckMode::Attached),
        ),
        "a contiguous branch selection cannot address a missing row",
    );
    assert!(matches!(
        invalid.error.current_context(),
        IngestGroupError::BranchSelectionRowOutOfBounds {
            row: 2,
            batch_rows: 2,
        }
    ));
    assert_eq!(invalid.preserved.len(), 1);
    for acks in invalid.preserved {
        acks.no_ack("the selected branch failed");
    }
    other_acks.ack_success();
    assert_eq!(other_completion.wait().await, AckOutcome::Ack);
    assert_eq!(
        failed_completion.wait().await,
        AckOutcome::NoAck("the selected branch failed".into())
    );

    let mut malformed = EntrypointDispatchBatch::from_inputs(vec![parametrized_input("acme", 1)])
        .expect("the fixture input must build");
    malformed.acks.clear();
    let plan_error = expect_failure(
        malformed.branch_selections(),
        "a branch plan requires aligned sidecars",
    );
    assert!(matches!(
        plan_error.current_context(),
        IngestGroupError::BranchInputRowCount {
            arrow_rows: 1,
            metadata_rows: 1,
            branch_keys: 1,
            ack_sets: 0,
        }
    ));

    let executor = Executor::default();
    let two_tenants = RelayRecordBatch::concat(vec![
        parametrized_input("acme", 10),
        parametrized_input("beta", 20),
    ])
    .expect("the fixture inputs share one schema");
    let prepared = prepare_parametrized_entrypoint_input(
        &executor,
        &SharedRemoteAckTiming::default(),
        two_tenants,
        BranchAckBoundary::Preserve,
    )
    .await
    .expect("an admitted input must prepare its branches");
    let [Ok(acme), Ok(beta)] = prepared.as_slice() else {
        panic!("the input must prepare one batch for each of its two tenants");
    };
    assert_eq!(acme.key, string_branch_key("tenant", "acme"));
    assert_eq!(beta.key, string_branch_key("tenant", "beta"));
    assert_eq!(acme.message_count(), 1);
    assert_eq!(beta.message_count(), 1);
    // A two-row input is below the inline bound, so its branches were built in the caller's own
    // poll without a data-path permit, and the charge came back with them.
    let snapshot = executor.snapshot();
    assert_eq!(snapshot.semaphore(CpuSemaphore::DataPath).admitted, 0);
    assert_eq!(snapshot.data.total_bytes, 0);
}

#[nervix_primitives::test]
async fn interleaved_source_records_keep_each_branch_batch_in_source_order() {
    let batch = EntrypointDispatchBatch::from_inputs(vec![
        parametrized_input("acme", 1),
        parametrized_input("beta", 2),
        parametrized_input("acme", 3),
    ])
    .expect("compatible branch inputs must concatenate");
    let runs = batch
        .branch_selections()
        .expect("aligned input has branches");
    assert_eq!(
        runs.iter()
            .map(|run| run.rows.as_slice())
            .collect::<Vec<_>>(),
        [&[0, 2][..], &[1][..]]
    );
    for (run, expected) in runs.into_iter().zip([&[1, 3][..], &[2][..]]) {
        let branch = batch
            .filter_branch(run, BranchAckBoundary::Preserve)
            .expect("one branch selection is valid");
        assert_eq!(
            branch.message_count(),
            u64::try_from(expected.len()).assured("two expected rows fit u64")
        );
        assert_eq!(branch.acks.len(), expected.len());
        for (index, value) in expected.iter().enumerate() {
            assert_eq!(
                branch.batch.value(index, "value").expect("readable value"),
                Some(RuntimeValue::I64(*value)),
            );
        }
    }
}

#[nervix_primitives::test]
async fn parametrized_root_without_children_acks_success() {
    let runtime = Runtime::default();
    let root_domain = domain("default");
    install_unpaced_test_domain(&runtime, &root_domain);
    let root_relay = named("tenant_orders");
    let root_services = test_relay_boundary_services();
    let owner_task = runtime
        .spawn_relay_owner_task(
            &root_domain,
            &root_relay,
            Unit::SINGLE,
            root_services.clone(),
            None,
        )
        .expect("a whole relay schedules its single unit");
    let root_key = branch_key([(named("tenant"), RuntimeValue::String("acme".to_string()))]);
    let root_ingestor: IngestorName = named("metric_ingestor");
    let root_metrics = runtime
        .inner
        .metrics
        .resolve_node_batch_metrics(NodeBatchMetricsSpec {
            unit: Unit::SINGLE,
            domain: &root_domain,
            kind: ModelKind::Ingestor,
            node: &ModelName::from(&root_ingestor),
            relay: &root_relay,
            physical_node_id: None,
            direction: "sent",
            branch: root_key.as_ref().map(BranchKey::fingerprint),
        });
    let mut root = BranchRuntime {
        key: root_key.clone(),
        work: None,
        remote_ack_timing: runtime.remote_ack_timing().clone(),
        executor: runtime.executor().clone(),
        unit_tenure: None,
        runtime: runtime.clone(),
        domain: root_domain.clone(),
        routing: None,
        routing_snapshot: None,
        domain_clock: test_domain_clock(&root_domain),
        owner: NodeUnitRef::new(
            NodeRef::new(ModelKind::Ingestor, root_ingestor),
            Unit::SINGLE,
        ),
        root_relay: root_relay.clone(),
        relays: [(
            root_relay.clone(),
            ConcreteRelayRuntime::new(ConcreteRelayRuntimeBuild {
                delivery_lifetime: CancellationToken::new(),
                executor: runtime.executor().clone(),
                runtime,
                domain: root_domain,
                relay: root_relay,
                services: root_services,
                key: root_key,
            }),
        )]
        .into_iter()
        .collect(),
        materialized_states: HashMap::default(),
        relay_state_epoch: None,
        processors: HashMap::default(),
        metrics: BranchRuntimeMetrics {
            source_dirty: BranchMetricsMark::default(),
            processor_dirty: HashMap::default(),
            source: Some(root_metrics),
            source_input: None,
            processor_inputs: HashMap::default(),
            processor_outputs: HashMap::default(),
        },
        _held: None,
    };
    let (acks, completion) = AckSet::root();
    let schema = test_schema(&[("tenant", ParseAsType::String)]);

    root.dispatch(
        RelayRecordBatch::single(
            schema,
            string_branch_key("tenant", "acme"),
            test_runtime_row([(
                "tenant".to_string(),
                RuntimeValue::String("acme".to_string()),
            )]),
            acks,
        )
        .expect("batch should build"),
    )
    .await;

    assert_eq!(
        timeout(Duration::from_secs(1), completion.wait())
            .await
            .expect("ack completion should resolve"),
        AckOutcome::Ack
    );
    owner_task
        .stop(TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should stop");
}

#[nervix_primitives::test]
async fn branch_entrypoint_dispatches_an_ingestor_prepared_batch_immediately() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let root_relay = named("notifications");
    let fanout = RelayBoundaryFanout::direct_with_capacity(nonzero_capacity(1));
    let mut fan_in =
        RelayRuntimeFanIn::new(fanout.runtime_consumer_receiver_for_mode(AckMode::Attached));
    let services = Arc::new(RelayBoundaryServices::new(
        fanout,
        1,
        0,
        Vec::new(),
        None,
        RelayPartitioning::Whole,
        nervix_primitives::sync::Arc::new(crate::runtime_ack::AckRootTracker::default()),
    ));
    let owner_task = runtime
        .spawn_relay_owner_task(&domain, &root_relay, Unit::SINGLE, services.clone(), None)
        .expect("a whole relay schedules its single unit");
    let schema = test_schema(&[("user_id", ParseAsType::U32)]);
    let parametrized_runtime = BranchExecutionRuntime::new(
        runtime,
        domain,
        named("notifications_ingestor"),
        BranchTemplate {
            revision: ProcessorPlanRevision::new(),
            owner: NodeUnitRef::new(
                NodeRef::new(
                    ModelKind::Ingestor,
                    named::<ModelName>("notifications_ingestor"),
                ),
                Unit::SINGLE,
            ),
            root_relay: root_relay.clone(),
            parametrizer: None,
            branch_ttl: None,
            branch_max_branches: None,
            relays: [(
                root_relay,
                RelayProcessorRelayTemplate {
                    services: services.clone(),
                },
            )]
            .into_iter()
            .collect(),
            processors: HashMap::default(),
            wasm_state_reset: None,
            partition_transition: None,
        },
        Duration::from_secs(30),
    );

    let batch = RelayRecordBatch::single(
        schema,
        None,
        test_runtime_row([("user_id".to_string(), RuntimeValue::U32(42))]),
        AckSet::empty(),
    )
    .expect("ingestor output batch should build");
    assert!(
        parametrized_runtime
            .sender()
            .send(Box::new(BranchHandOver::counted_apart(batch)))
            .await
            .is_ok(),
        "branch entrypoint should accept an ingestor-prepared batch"
    );

    let batch = timeout(Duration::from_millis(100), fan_in.recv())
        .await
        .expect("branch entrypoint must not apply a second flush delay")
        .expect("runtime consumer should remain open");
    assert_eq!(batch.message_count(), 1);

    parametrized_runtime.stop(RouteStop::Finish).await;
    owner_task
        .stop(TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should stop");
}

/// One unparametrized relay whose one runtime consumer nobody reads yet, so deliveries into it wait
/// for room once its buffers are full, and the branch template of a route of the ingestor
/// `notifications_ingestor` that delivers into it.
struct UnreadRelay {
    runtime: Runtime,
    domain: DomainName,
    fan_in: RelayRuntimeFanIn,
    owner_task: RelayOwnerTask,
    template: BranchTemplate,
}

impl UnreadRelay {
    fn start() -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let root_relay = named("notifications");
        let fanout = RelayBoundaryFanout::direct_with_capacity(nonzero_capacity(1));
        let fan_in =
            RelayRuntimeFanIn::new(fanout.runtime_consumer_receiver_for_mode(AckMode::Attached));
        let services = Arc::new(RelayBoundaryServices::new(
            fanout,
            1,
            0,
            Vec::new(),
            None,
            RelayPartitioning::Whole,
            nervix_primitives::sync::Arc::new(crate::runtime_ack::AckRootTracker::default()),
        ));
        let owner_task = runtime
            .spawn_relay_owner_task(&domain, &root_relay, Unit::SINGLE, services.clone(), None)
            .expect("a whole relay schedules its single unit");
        let template = BranchTemplate {
            revision: ProcessorPlanRevision::new(),
            owner: NodeUnitRef::new(
                NodeRef::new(
                    ModelKind::Ingestor,
                    named::<ModelName>("notifications_ingestor"),
                ),
                Unit::SINGLE,
            ),
            root_relay: root_relay.clone(),
            parametrizer: None,
            branch_ttl: None,
            branch_max_branches: None,
            relays: [(root_relay, RelayProcessorRelayTemplate { services })]
                .into_iter()
                .collect(),
            processors: HashMap::default(),
            wasm_state_reset: None,
            partition_transition: None,
        };
        Self {
            runtime,
            domain,
            fan_in,
            owner_task,
            template,
        }
    }
}

/// The schema of the rows the tests below hand a route.
fn user_schema() -> Arc<CompiledSchema> {
    test_schema(&[("user_id", ParseAsType::U32)])
}

/// Hands `route` one row per user id, each as the input `input` makes of its batch, and returns
/// each row's acknowledgement completion, in the same order.
async fn send_user_rows<Input>(
    route: &mpsc::Sender<Input>,
    user_ids: std::ops::RangeInclusive<u32>,
    input: impl Fn(RelayRecordBatch) -> Input,
) -> Vec<AckCompletion> {
    let schema = user_schema();
    let mut completions = Vec::new();
    for user_id in user_ids {
        let (acks, completion) = AckSet::root();
        let batch = RelayRecordBatch::single(
            schema.clone(),
            None,
            test_runtime_row([("user_id".to_string(), RuntimeValue::U32(user_id))]),
            acks.attached(),
        )
        .expect("ingestor output batch should build");
        assert!(
            route.send(input(batch)).await.is_ok(),
            "the route takes input while it runs"
        );
        acks.ack_success();
        completions.push(completion);
    }
    completions
}

/// Waits for each of `completions` and asserts that an enforced stop refused it with its reason.
async fn assert_refused_by_the_enforced_stop(completions: Vec<AckCompletion>) {
    for completion in completions {
        match timeout(Duration::from_secs(1), completion.wait())
            .await
            .expect("the row's acknowledgement resolves with the stop")
        {
            AckOutcome::NoAck(reason) => assert_eq!(reason, ENFORCED_ROUTE_STOP),
            other => panic!("the row must be refused with the stop's reason, got {other:?}"),
        }
    }
}

/// A parametrized entrypoint of one unparametrized relay whose one runtime consumer nobody reads yet, so
/// the entrypoint's deliveries wait for room once the relay's buffers are full.
struct UnreadEntrypoint {
    fan_in: RelayRuntimeFanIn,
    owner_task: RelayOwnerTask,
    parametrized: Arc<BranchExecutionRuntime>,
}

impl UnreadEntrypoint {
    fn start() -> Self {
        let UnreadRelay {
            runtime,
            domain,
            fan_in,
            owner_task,
            template,
        } = UnreadRelay::start();
        let parametrized = BranchExecutionRuntime::new(
            runtime,
            domain,
            named("notifications_ingestor"),
            template,
            Duration::from_secs(30),
        );
        Self {
            fan_in,
            owner_task,
            parametrized,
        }
    }

    /// Hands the entrypoint one row per user id and returns each row's acknowledgement
    /// completion, in the same order.
    async fn send(&self, user_ids: std::ops::RangeInclusive<u32>) -> Vec<AckCompletion> {
        send_user_rows(&self.parametrized.sender(), user_ids, |batch| {
            Box::new(BranchHandOver::counted_apart(batch))
        })
        .await
    }

    /// Reads rows from the relay until `count` arrived, acknowledging each batch, and returns
    /// their user ids in the order they arrived.
    async fn receive(&mut self, count: usize) -> Vec<RuntimeValue> {
        let mut delivered = Vec::new();
        while delivered.len() < count {
            let batch = timeout(Duration::from_secs(60), self.fan_in.recv())
                .await
                .expect("each row reaches the consumer once it reads")
                .expect("the consumer stays open");
            for index in 0..batch.record_batch().num_rows() {
                let row = batch.runtime_row(index).expect("one Arrow row");
                delivered.push(row_value(&row, "user_id").expect("every row carries its user id"));
            }
            batch.ack_success();
        }
        delivered
    }
}

/// More rows than the relay's buffers hold, so the last of them wait behind a delivery in hand.
const ROWS_PAST_THE_RELAY_BUFFERS: u32 = 8;

/// A planned stop of a parametrized route has no limit of its own: it waits for every delivery in
/// hand and every batch queued behind it, however long the relay keeps them waiting, and loses
/// none of them.
#[nervix_primitives::test(start_paused = true)]
async fn a_planned_route_stop_finishes_every_delivery_however_long_it_waits() {
    let mut entrypoint = UnreadEntrypoint::start();
    let completions = entrypoint.send(1..=ROWS_PAST_THE_RELAY_BUFFERS).await;
    let parametrized = entrypoint.parametrized.clone();
    let stop =
        nervix_primitives::task::spawn(async move { parametrized.stop(RouteStop::Finish).await });

    nervix_primitives::time::sleep(Duration::from_secs(60)).await;
    assert!(
        !stop.is_finished(),
        "the stop waits for the deliveries the relay holds back, past any grace"
    );

    let delivered = entrypoint.receive(completions.len()).await;
    timeout(Duration::from_secs(60), stop)
        .await
        .expect("the stop ends once every delivery is in")
        .expect("the stop does not panic");
    let expected = (1..=ROWS_PAST_THE_RELAY_BUFFERS)
        .map(RuntimeValue::U32)
        .collect::<Vec<_>>();
    assert_eq!(delivered, expected, "every row arrives once, in order");
    for completion in completions {
        assert_eq!(
            timeout(Duration::from_secs(60), completion.wait())
                .await
                .expect("each acknowledgement resolves"),
            AckOutcome::Ack
        );
    }
    entrypoint
        .owner_task
        .stop(TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should stop");
}

/// An enforced stop ends a parametrized route at once: the delivery in hand ends and every batch
/// queued behind it is refused with the stop's reason, without waiting for the relay.
#[nervix_primitives::test(start_paused = true)]
async fn an_enforced_route_stop_ends_its_deliveries_at_once_and_refuses_what_it_holds() {
    let entrypoint = UnreadEntrypoint::start();
    let completions = entrypoint.send(1..=ROWS_PAST_THE_RELAY_BUFFERS).await;
    let UnreadEntrypoint {
        fan_in,
        owner_task,
        parametrized,
        ..
    } = entrypoint;

    timeout(Duration::from_secs(1), parametrized.stop(RouteStop::Now))
        .await
        .expect("an enforced stop waits for no delivery the relay holds back");

    let last = completions.into_iter().last().expect("the test sends rows");
    assert_refused_by_the_enforced_stop(vec![last]).await;
    // The consumer leaves, so the relay owner stops holding what reached it before the stop.
    drop(fan_in);
    owner_task
        .stop(TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should stop");
}

/// A checkpoint of the branch record waits for every hand-over the entry point accepted before the
/// request, however long the relay keeps it waiting, and for nothing accepted after it: input that
/// keeps arriving behind a full relay never holds the answer back.
#[nervix_primitives::test(start_paused = true)]
async fn a_checkpoint_waits_only_for_the_hand_overs_accepted_before_it() {
    let mut entrypoint = UnreadEntrypoint::start();
    let before = entrypoint.send(1..=ROWS_PAST_THE_RELAY_BUFFERS).await;
    let parametrized = entrypoint.parametrized.clone();
    let checkpoint =
        nervix_primitives::task::spawn(async move { parametrized.checkpoint().await.is_ok() });
    // Every task is idle before the paused clock advances, so the supervisor has taken the
    // request before the rows below reach it.
    nervix_primitives::time::sleep(Duration::from_secs(1)).await;
    let after = entrypoint
        .send(ROWS_PAST_THE_RELAY_BUFFERS + 1..=2 * ROWS_PAST_THE_RELAY_BUFFERS)
        .await;

    nervix_primitives::time::sleep(Duration::from_secs(60)).await;
    assert!(
        !checkpoint.is_finished(),
        "the checkpoint waits for the hand-overs accepted before it while the relay is full"
    );

    let mut delivered = entrypoint.receive(before.len()).await;
    timeout(Duration::from_secs(60), checkpoint)
        .await
        .expect(
            "the checkpoint is answered once the hand-overs before it are in, while later ones \
             still wait",
        )
        .expect("the checkpoint requester does not panic");

    delivered.extend(entrypoint.receive(after.len()).await);
    let expected = (1..=2 * ROWS_PAST_THE_RELAY_BUFFERS)
        .map(RuntimeValue::U32)
        .collect::<Vec<_>>();
    assert_eq!(delivered, expected, "every row arrives once, in order");
    for completion in before.into_iter().chain(after) {
        assert_eq!(
            timeout(Duration::from_secs(60), completion.wait())
                .await
                .expect("each acknowledgement resolves"),
            AckOutcome::Ack
        );
    }
    // Nothing is in hand or queued any more, so the next request is answered at once. The fixture
    // places no runtime state, so the answer is the capture's placement refusal.
    let answer = timeout(Duration::from_secs(1), entrypoint.parametrized.checkpoint())
        .await
        .expect("a checkpoint with nothing admitted before it is answered at once");
    match answer {
        Err(error) => assert!(
            matches!(
                error.current_context(),
                OwnershipHandoffError::StatePlacement { .. }
            ),
            "the answer is the capture's own outcome, got {error:#}"
        ),
        Ok(_) => panic!("the fixture places no runtime state for the branch record"),
    }
    entrypoint.parametrized.stop(RouteStop::Finish).await;
    entrypoint
        .owner_task
        .stop(TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should stop");
}

/// Hands `route` one row of `key` carrying `user_id`, and returns its acknowledgement completion. A
/// route that stops taking input fails the test instead of holding it forever.
async fn send_keyed_row(
    route: &mpsc::Sender<Box<BranchHandOver>>,
    key: &Option<BranchKey>,
    user_id: u32,
) -> AckCompletion {
    let (acks, completion) = AckSet::root();
    let batch = RelayRecordBatch::single(
        user_schema(),
        key.clone(),
        test_runtime_row([("user_id".to_string(), RuntimeValue::U32(user_id))]),
        acks.attached(),
    )
    .expect("ingestor output batch should build");
    let sent = timeout(
        Duration::from_secs(60),
        route.send(Box::new(BranchHandOver::counted_apart(batch))),
    )
    .await
    .expect("the route takes each row within a minute");
    assert!(sent.is_ok(), "the route takes input while it runs");
    acks.ack_success();
    completion
}

/// A branch whose lifetime its parametrizer's partition ends while the entry point's deliveries of
/// it wait for room keeps delivering: the row in hand, the rows queued behind it and a row of the
/// key's next lifetime arrive once, in order, and none is refused. The partition ends a lifetime as
/// its limit retires the least recently used branch, and creates the key anew for a later record.
/// A refusal fails the row's acknowledgement, and an acknowledging source then sends its whole
/// batch again, so every path that took that batch the first time takes it twice.
#[nervix_primitives::test(start_paused = true)]
async fn a_branch_its_partition_replaces_while_its_deliveries_wait_delivers_every_row_once() {
    let UnreadRelay {
        runtime,
        domain,
        mut fan_in,
        owner_task,
        mut template,
    } = UnreadRelay::start();
    let parametrizer = named::<nervix_models::ParametrizerName>("test_branch");
    template.parametrizer = Some(parametrizer.clone());
    let acme = string_branch_key("tenant", "acme");
    let acme_key = acme.clone().expect("one string field forms a key");
    let partition = runtime.install_test_branch_partition(
        &domain,
        &parametrizer,
        Unit::SINGLE,
        named("node-1"),
        [(acme_key.clone(), 1)],
    );
    install_test_domain_execution(
        &runtime,
        &domain,
        tenant_parametrizer_schedule(),
        DomainRoutingSnapshot::default(),
    );
    let route = BranchExecutionRuntime::new(
        runtime,
        domain,
        named("notifications_ingestor"),
        template,
        Duration::from_secs(30),
    );
    let sender = route.sender();
    let mut completions = Vec::new();
    for user_id in 1..=ROWS_PAST_THE_RELAY_BUFFERS {
        completions.push(send_keyed_row(&sender, &acme, user_id).await);
    }
    // Every task is idle before the paused clock advances, so the route has taken every row and
    // its delivery of acme waits for room.
    nervix_primitives::time::sleep(Duration::from_secs(1)).await;
    // The partition ends acme's first lifetime and creates acme anew in one publication, so acme's
    // later rows find their branch in the table.
    partition.publish(
        2,
        [
            (
                acme_key.clone(),
                1,
                nervix_interconnect::BranchDecisionKind::Remove,
            ),
            (acme_key, 3, nervix_interconnect::BranchDecisionKind::Create),
        ],
    );
    nervix_primitives::time::sleep(Duration::from_secs(1)).await;
    let last_row = ROWS_PAST_THE_RELAY_BUFFERS + 1;
    completions.push(send_keyed_row(&sender, &acme, last_row).await);

    // A refused row never arrives, so the read ends when the relay stays quiet.
    let mut delivered = Vec::new();
    while delivered.len() < completions.len() {
        let Ok(Some(batch)) = timeout(Duration::from_secs(60), fan_in.recv()).await else {
            break;
        };
        for index in 0..batch.record_batch().num_rows() {
            let row = batch.runtime_row(index).expect("one Arrow row");
            delivered.push(row_value(&row, "user_id").expect("every row carries its user id"));
        }
        batch.ack_success();
    }
    let mut refused = Vec::new();
    for (user_id, completion) in (1..=last_row).zip(completions) {
        let outcome = timeout(Duration::from_secs(60), completion.wait())
            .await
            .expect("each acknowledgement resolves");
        if outcome != AckOutcome::Ack {
            refused.push((user_id, outcome));
        }
    }
    assert!(
        refused.is_empty(),
        "no row is refused while its branch still delivers, got {refused:?}"
    );
    let expected = (1..=last_row).map(RuntimeValue::U32).collect::<Vec<_>>();
    assert_eq!(delivered, expected, "every row arrives once, in order");
    route.stop(RouteStop::Finish).await;
    owner_task
        .stop(TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should stop");
}

/// An enforced stop refuses, with its reason, both what an ingestor's route still buffers for its
/// flush and what it had not taken yet, and none of it reaches the relay.
#[nervix_primitives::test(start_paused = true)]
async fn an_enforced_route_stop_refuses_what_the_routes_flush_still_holds() {
    let UnreadRelay {
        runtime,
        domain,
        mut fan_in,
        owner_task,
        template,
    } = UnreadRelay::start();
    let route = IngestorRouteRuntime::new(
        runtime,
        domain,
        named("notifications_ingestor"),
        IngestorRouteTemplate {
            branch: template,
            ack_boundary: BranchAckBoundary::Preserve,
            // The route's flush never comes due within the test, so a row it took stays in its
            // buffer until the stop.
            flush_policy: RuntimeFlushPolicy::Each {
                interval: Duration::from_secs(3600),
                max_batch_size: u64::MAX,
            },
        },
        Duration::from_secs(30),
    );
    let mut completions = send_user_rows(&route.sender(), 1..=1, std::convert::identity).await;
    // The route takes the first row into its flush buffer before the test goes on.
    nervix_primitives::time::sleep(Duration::from_millis(1)).await;
    // Nothing yields between this send and the stop, so the route has not taken this row yet.
    completions.extend(send_user_rows(&route.sender(), 2..=2, std::convert::identity).await);

    timeout(Duration::from_secs(1), route.stop(RouteStop::Now))
        .await
        .expect("an enforced stop waits for nothing");

    assert_refused_by_the_enforced_stop(completions).await;
    assert!(
        timeout(Duration::from_secs(1), fan_in.recv())
            .await
            .is_err(),
        "no refused row reaches the relay"
    );
    drop(fan_in);
    owner_task
        .stop(TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should stop");
}

#[nervix_primitives::test]
async fn ingestor_and_reingestor_routes_apply_size_boundaries_independently_per_branch() {
    let cases = [
        (
            ModelKind::Ingestor,
            BranchAckBoundary::Preserve,
            "notifications_ingestor",
        ),
        (
            ModelKind::Reingestor,
            BranchAckBoundary::Reingestor(AckMode::Attached),
            "notifications_reingestor",
        ),
    ];
    for (entity_kind, ack_boundary, source) in cases {
        nervix_primitives::task::consume_budget().await;
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let root_relay = named("notifications");
        let fanout = RelayBoundaryFanout::direct_with_capacity(nonzero_capacity(4));
        let mut fan_in =
            RelayRuntimeFanIn::new(fanout.runtime_consumer_receiver_for_mode(AckMode::Attached));
        let services = Arc::new(RelayBoundaryServices::new(
            fanout,
            1,
            0,
            Vec::new(),
            None,
            RelayPartitioning::Whole,
            nervix_primitives::sync::Arc::new(crate::runtime_ack::AckRootTracker::default()),
        ));
        let owner_task = runtime
            .spawn_relay_owner_task(&domain, &root_relay, Unit::SINGLE, services.clone(), None)
            .expect("a whole relay schedules its single unit");
        let schema = test_schema(&[
            ("tenant", ParseAsType::String),
            ("user_id", ParseAsType::U32),
        ]);
        let batch = |tenant: &str, user_id| {
            RelayRecordBatch::single(
                schema.clone(),
                string_branch_key("tenant", tenant),
                test_runtime_row([
                    (
                        "tenant".to_string(),
                        RuntimeValue::String(tenant.to_string()),
                    ),
                    ("user_id".to_string(), RuntimeValue::U32(user_id)),
                ]),
                AckSet::empty(),
            )
            .expect("ingestor output batch should build")
        };
        let acme_one = batch("acme", 1);
        let max_batch_size = acme_one.estimated_bytes() + 1;
        let route_runtime = IngestorRouteRuntime::new(
            runtime,
            domain,
            named(source),
            IngestorRouteTemplate {
                branch: BranchTemplate {
                    revision: ProcessorPlanRevision::new(),
                    owner: NodeUnitRef::new(
                        NodeRef::new(entity_kind, named::<ModelName>(source)),
                        Unit::SINGLE,
                    ),
                    root_relay: root_relay.clone(),
                    parametrizer: None,
                    branch_ttl: None,
                    branch_max_branches: None,
                    relays: [(
                        root_relay,
                        RelayProcessorRelayTemplate {
                            services: services.clone(),
                        },
                    )]
                    .into_iter()
                    .collect(),
                    processors: HashMap::default(),
                    wasm_state_reset: None,
                    partition_transition: None,
                },
                ack_boundary,
                flush_policy: RuntimeFlushPolicy::Each {
                    interval: Duration::from_secs(10),
                    max_batch_size,
                },
            },
            Duration::from_secs(30),
        );

        route_runtime
            .sender()
            .send(acme_one)
            .await
            .expect("acme batch should enter the route");
        route_runtime
            .sender()
            .send(batch("beta", 1))
            .await
            .expect("beta batch should enter the route");
        assert!(
            timeout(Duration::from_millis(50), fan_in.recv())
                .await
                .is_err(),
            "different branches must not share a size boundary"
        );

        route_runtime
            .sender()
            .send(batch("acme", 2))
            .await
            .expect("second acme batch should enter the route");
        let acme = timeout(Duration::from_secs(1), fan_in.recv())
            .await
            .expect("acme size boundary should flush")
            .expect("runtime consumer should remain open");
        assert_eq!(key_label(&acme.key), r#"{"tenant":"acme"}"#);
        assert_eq!(acme.message_count(), 2);
        assert!(
            timeout(Duration::from_millis(50), fan_in.recv())
                .await
                .is_err(),
            "beta must remain pending until its own size boundary"
        );

        route_runtime
            .sender()
            .send(batch("beta", 2))
            .await
            .expect("second beta batch should enter the route");
        let beta = timeout(Duration::from_secs(1), fan_in.recv())
            .await
            .expect("beta size boundary should flush")
            .expect("runtime consumer should remain open");
        assert_eq!(key_label(&beta.key), r#"{"tenant":"beta"}"#);
        assert_eq!(beta.message_count(), 2);

        route_runtime.stop(RouteStop::Finish).await;
        owner_task
            .stop(TaskStopWait::Finish {
                report_after: Duration::from_secs(1),
            })
            .await
            .expect("relay owner should stop");
    }
}

#[nervix_primitives::test]
async fn accepted_work_parametrized_input_waits_for_room_and_keeps_its_acknowledgements() {
    let executor = single_worker_executor();
    let held = crate::runtime::fill_room_for(&executor, nervix_execution::DataKind::Completion);

    let ack_timing = SharedRemoteAckTiming::default();
    let mut prepared = Box::pin(prepare_parametrized_entrypoint_input(
        &executor,
        &ack_timing,
        parametrized_input("acme", 10),
        BranchAckBoundary::Preserve,
    ));

    assert!(
        futures_util::poll!(prepared.as_mut()).is_pending(),
        "accepted input must wait for room without failing or losing its acknowledgements"
    );
    drop(held);

    let branches = prepared
        .await
        .assured("the input is valid and the total has room again");
    assert_eq!(branches.len(), 1);
    let batch = branches
        .into_iter()
        .next()
        .verified("the length above is one")
        .assured("the input's only branch is valid");
    assert_eq!(batch.message_count(), 1);
    assert_eq!(batch.acks.len(), 1);
    assert_eq!(executor.snapshot().data.total_bytes, 0);
}

#[nervix_primitives::test]
async fn accepted_work_branch_input_keeps_acknowledgements_alive_during_wait() {
    let executor = single_worker_executor();
    let held = crate::runtime::fill_room_for(&executor, nervix_execution::DataKind::Completion);
    let (acks, mut completion) = AckSet::root();
    let row = parametrized_input("acme", 10);
    let mut input = RelayRecordBatch::concat(vec![row.clone(), row.clone(), row])
        .assured("the three rows share their schema and branch");
    // Empty sidecars surround the live root, so its retained renewal presence must include the
    // whole input, rather than only its first or last row.
    input.acks = vec![AckSet::empty(), acks, AckSet::empty()].into();
    let ack_timing = SharedRemoteAckTiming::default();
    let mut prepared = Box::pin(prepare_parametrized_entrypoint_input(
        &executor,
        &ack_timing,
        input,
        BranchAckBoundary::Preserve,
    ));
    for _ in 0..3 {
        nervix_primitives::task::consume_budget().await;
        let progress = nervix_primitives::select! {
            biased;
            _ = &mut prepared => panic!("accepted input keeps waiting while its class is full"),
            progress = timeout(ack_timing.ack_alive_interval() * 2, completion.wait_for_progress()) => {
                progress.assured("the retained acknowledgement is renewed while admission waits")
            }
        };
        assert_eq!(progress, AckProgress::Alive);
    }
    drop(held);
    let branches = prepared
        .await
        .assured("the input completes after room frees");
    for branch in branches {
        let branch = branch.assured("the retained branch is valid");
        assert_eq!(branch.message_count(), 3);
        for acks in &branch.acks {
            acks.ack_success();
        }
    }
    assert_eq!(completion.wait().await, AckOutcome::Ack);
}

#[nervix_primitives::test]
async fn an_unfolding_payload_runs_behind_the_data_path_semaphore() {
    let executor = Executor::default();
    let runtime = Runtime::with_executor(executor.clone());
    let codec = unfolding_event_codec(".[]");
    let mut collector = IngestRouteCollector::new(
        IngestMetadataProjection::none(),
        8,
        grouped_event_ingestor_metrics(),
        nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
    );

    let events = decode_batch(
        &runtime,
        &mut collector,
        &codec,
        &[br#"[{"user_id":1},{"user_id":2}]"#],
    )
    .await;

    assert_eq!(decoded_runs(&events), [(0, 2)]);
    let snapshot = executor.snapshot();
    let data_path = snapshot.semaphore(CpuSemaphore::DataPath);
    assert_eq!(data_path.admitted, 1);
    assert_eq!(data_path.completed, 1);
    assert_eq!(
        snapshot.data.total_bytes, 0,
        "the job's charge goes back once its messages are appended"
    );
}

#[test]
fn a_refused_unfolding_judges_nothing() {
    let refused = stopped_decoding(DecodingStopped::Execution(Report::new(
        ExecutionError::PoolClosed { class: "data_path" },
    )));
    assert!(
        matches!(
            refused.current_context(),
            crate::runtime::ingest_decoding::UnfoldingNotAdmitted
        ),
        "an unfolding the stopping node no longer admits is never judged: {refused:?}"
    );
}

/// A fully held data-path semaphore is backpressure: a payload's decoding waits for a permit,
/// judging nothing meanwhile, and the payload unfolds once one frees.
#[nervix_primitives::test]
async fn a_node_without_room_to_unfold_a_payload_holds_it_until_a_permit_frees() {
    let executor = single_worker_executor();
    let runtime = Runtime::with_executor(executor.clone());
    let filled = FilledCpuPlace::fill(&executor, CpuSemaphore::DataPath).await;
    let codec = unfolding_event_codec(".[]");
    let mut collector = IngestRouteCollector::new(
        IngestMetadataProjection::none(),
        8,
        grouped_event_ingestor_metrics(),
        nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
    );

    let batch: [&[u8]; 1] = [br#"[{"user_id":1},{"user_id":2}]"#];
    let mut unfolding = Box::pin(decode_batch(&runtime, &mut collector, &codec, &batch));
    let first_poll = std::future::poll_fn(|context| {
        std::task::Poll::Ready(std::future::Future::poll(unfolding.as_mut(), context))
    })
    .await;
    assert!(
        first_poll.is_pending(),
        "a fully held data-path semaphore holds the decoding back instead of refusing it"
    );
    filled.release().await;
    let events = unfolding.await;
    assert_eq!(decoded_runs(&events), [(0, 2)]);
    assert_eq!(collector.decoded_rows(), 2);
}

/// A message whose value for a read metadata field its declared type cannot hold is refused before
/// routing: its ACK resolves through the routes' error arms, which end it unacknowledged
/// with the error's text where the ingestor has no route, and the other messages of its group stay,
/// in order and with their own ACKs. A group none of whose messages was refused comes back whole.
#[nervix_primitives::test]
async fn a_message_whose_read_metadata_value_its_type_cannot_hold_is_refused_before_routing() {
    use nervix_connector::{IngestRowHeaders, RetainedIngestMetadata, RetainedIngestMetadataValue};
    use nervix_models::{IngestorMetadataDeclaration, IngestorMetadataField, IngestorMetadataType};

    const FIELDS: &[IngestorMetadataField] = &[IngestorMetadataField::new(
        "timestamp",
        IngestorMetadataType::Datetime,
    )];
    let runtime = Runtime::default();
    let test_domain = domain("default");
    install_unpaced_test_domain(&runtime, &test_domain);
    let projection =
        IngestMetadataProjection::reading(IngestorMetadataDeclaration::new(FIELDS), ["timestamp"])
            .expect("the projection reads a declared field");
    let refused = RetainedIngestMetadata::from_values(
        0,
        vec![RetainedIngestMetadataValue::Unrepresentable {
            ty: IngestorMetadataType::Datetime,
            value: "the AMQP timestamp 946684800000 seconds after the Unix epoch".to_string(),
        }],
    );
    let admitted = RetainedIngestMetadata::from_values(
        0,
        vec![RetainedIngestMetadataValue::Datetime(
            Timestamp::from_unix_nanos(1),
        )],
    );
    let metadata_rows = [
        IngestMetadataRow {
            fields: &refused,
            headers: IngestRowHeaders::NONE,
            position: None,
        },
        IngestMetadataRow {
            fields: &admitted,
            headers: IngestRowHeaders::NONE,
            position: None,
        },
    ];
    let tracker = Arc::new(AckRootTracker::default());
    let (refused_acks, refused_completion) = AckSet::tracked_root(tracker.clone());
    let (admitted_acks, _admitted_completion) = AckSet::tracked_root(tracker.clone());
    let mut rows = two_ingest_rows();
    rows.ingest_metadata = ingest_metadata_for_test(projection.clone(), &metadata_rows);
    rows.acks = vec![refused_acks, admitted_acks];
    let context = IngestGroupContext {
        handles: IngestTaskHandles::detached(&test_domain, runtime.executor()),
        domain: test_domain.clone(),
        ingestor: named("rabbit_orders"),
        timestamp_source: None,
        output_routes: Arc::new(BoundIngestorRoutes {
            routes: Vec::new(),
            metadata: projection.clone(),
        }),
        filter_where: None,
    };
    let routing = DomainRoutingSnapshot::default();
    let mut collector = IngestRouteCollector::new(
        projection,
        2,
        grouped_event_ingestor_metrics(),
        nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
    );

    let remaining = runtime
        .refuse_unrepresentable_metadata(
            &routing,
            &context,
            rows,
            &mut collector,
            Timestamp::from_unix_nanos(5),
        )
        .await
        .expect("a refused message leaves a consistent group");

    assert_eq!(remaining.len(), 1);
    assert_eq!(
        remaining.batch.value(0, "value").expect("readable"),
        Some(RuntimeValue::I64(2))
    );
    assert!(remaining.ingest_metadata.refusal(0).is_none());
    assert!(
        collector.input_refused,
        "the ingestor writes no arm of its own, so its own list refuses the error"
    );
    assert_eq!(
        timeout(Duration::from_secs(1), refused_completion.wait())
            .await
            .expect("the refused message's ACK resolves"),
        AckOutcome::NoAck(
            "metadata.timestamp holds the AMQP timestamp 946684800000 seconds after the Unix \
             epoch, which no DATETIME holds"
                .to_string()
        )
    );
    assert_eq!(
        tracker.outstanding(),
        1,
        "the admitted message keeps its ACK for routing"
    );

    let untouched = runtime
        .refuse_unrepresentable_metadata(
            &routing,
            &context,
            two_ingest_rows(),
            &mut collector,
            Timestamp::from_unix_nanos(5),
        )
        .await
        .expect("a group without refusals comes back whole");
    assert_eq!(untouched.len(), 2);
}

/// An open group reports exactly what its record builder holds in the node's line for ingest, as
/// the node's own bytes, and gives them back when it closes into rows; the finished rows count
/// through their claim instead.
#[nervix_primitives::test]
async fn an_open_ingest_group_reports_what_its_builder_holds_until_it_closes() {
    let runtime = Runtime::default();
    let memory = runtime.executor().held_memory().clone();
    let ingest = || {
        let report = memory.report();
        (
            report
                .bytes_of(nervix_models::HeldMemoryHolder::Ingest)
                .assured("a report lists every kind of holder"),
            report.total_bytes,
        )
    };
    let codec = grouped_event_codec();
    let mut collector = IngestRouteCollector::new(
        IngestMetadataProjection::none(),
        8,
        grouped_event_ingestor_metrics(),
        nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
    )
    .held_in(runtime.executor());
    assert_eq!(ingest(), (0, 0));
    for user_id in 0..3i64 {
        let payload = format!(r#"{{"user_id":{user_id}}}"#);
        decode_batch(&runtime, &mut collector, &codec, &[payload.as_bytes()]).await;
        accept_runs(&mut collector, vec![(1, AckSet::empty())])
            .expect("each decoded payload should be accepted");
    }
    let (open, total) = ingest();
    assert!(open > 0, "the open group's builder holds three rows");
    assert_eq!(open, total, "the builder is the group's own memory");
    let (_, rows) = collector
        .take_pending()
        .expect("the group must close")
        .expect("the group holds rows");
    assert_eq!(
        ingest().0,
        0,
        "the closed group gives its builder's bytes back; its rows count where they are held"
    );
    assert_eq!(
        open,
        rows.batch.held_bytes(),
        "the builder reported exactly what its batch carries"
    );
}

fn small_data_runtime(data_kib: u64) -> Runtime {
    let executor = Executor::new(nervix_execution::ExecutionConfig {
        data: nervix_execution::DataLimits {
            data: ubyte::ByteUnit::Kibibyte(data_kib),
            ..nervix_execution::ExecutionConfig::default().data
        },
        limits: nervix_execution::OperationLimits {
            relay_encoded_bytes: ubyte::ByteUnit::Kibibyte(4),
            relay_decoded_bytes: ubyte::ByteUnit::Kibibyte(4),
            relay_scratch_bytes: ubyte::ByteUnit::Kibibyte(4),
            ..nervix_execution::OperationLimits::default()
        },
        ..nervix_execution::ExecutionConfig::default()
    })
    .assured("a Data that holds two small relay operations is consistent");
    Runtime::with_executor(executor)
}

/// A single schemaful payload larger than half of Data decodes cleanly without waiting for room
/// held by its own raw bytes, and leaves no held memory once its closed batch is dropped.
#[nervix_primitives::test]
async fn a_schemaful_payload_above_half_of_data_decodes_and_counts_in_ingest_line() {
    let runtime = small_data_runtime(64);
    let codec = grouped_event_codec();
    let line = runtime
        .executor()
        .held_memory()
        .line(nervix_models::HeldMemoryHolder::Ingest);
    let mut payload = br#"{"user_id":11}"#.to_vec();
    payload.resize(40 * 1024, b' ');
    let mut collector = decoding_collector().held_in(runtime.executor());
    let mut decoding = BatchDecoding::new(
        &codec,
        [BatchPayload::Lent(payload.as_slice())],
        1_024,
        RefusedPayloadBytes::Discard,
    )
    .held_in(line);

    let mut runs = Vec::new();
    loop {
        let event = timeout(
            Duration::from_secs(5),
            decoding.next(&runtime, runtime.executor(), &mut collector),
        )
        .await
        .expect("a payload above half of Data never waits for itself")
        .expect("the test executor admits every job");
        match event {
            DecodeEvent::Run { messages, .. } => runs.push((messages, AckSet::empty())),
            DecodeEvent::Ended { .. } => {}
            DecodeEvent::Failed { report, .. } => panic!("unexpected decode failure: {report:?}"),
            DecodeEvent::GroupFull => panic!("a single payload needs no mid-batch flush"),
            DecodeEvent::Finished => break,
        }
    }
    assert_eq!(runs.len(), 1);
    accept_runs(&mut collector, runs).expect("the decoded run is accepted");
    let (_, rows) = collector
        .take_pending()
        .expect("the group closes")
        .expect("the group holds the decoded row");
    assert_eq!(
        rows.batch.value(0, "user_id").expect("readable"),
        Some(RuntimeValue::I64(11))
    );
    drop(rows);
    assert_eq!(runtime.executor().data_memory().refused, 0);
    assert_eq!(runtime.executor().data_memory().total_bytes, 0);
}

fn padded_event_schema() -> Arc<CompiledSchema> {
    Arc::new(compile_schema(&CreateSchema {
        labels: Default::default(),
        name: named("padded_event"),
        fields: vec![
            SchemaField {
                name: named("user_id"),
                ty: ParseAsType::I64,
                optional: false,
                sensitive: false,
            },
            SchemaField {
                name: named("pad"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            },
        ],
    }))
}

fn padded_event_codec() -> Arc<CompiledCodec> {
    let schema = padded_event_schema();
    compile_codec(
        &CreateCodec {
            labels: Default::default(),
            name: named("padded_event_codec"),
            wire_format: CodecWireFormat::Json {
                wire_schema: named("padded_event_wire"),
            },
            schema: named("padded_event"),
            encoding_rules: Vec::new(),
        },
        schema,
        ResolvedCodecWireFormat::Json(
            (&CreateWireSchema {
                labels: Default::default(),
                name: named("padded_event_wire"),
                strictness: Default::default(),
                fields: vec![
                    WireSchemaField {
                        name: named("user_id"),
                        ty: JsonType::Integer,
                        optional: false,
                    },
                    WireSchemaField {
                        name: named("pad"),
                        ty: JsonType::String,
                        optional: false,
                    },
                ],
            })
                .into(),
        ),
    )
    .expect("the padded event codec should compile")
}

fn unfolding_padded_event_codec(program: &str) -> Arc<CompiledCodec> {
    let transformations = CodecJaqTransformations {
        on_ingestion: Some(program.to_string()),
        on_emitting: None,
        on_emitting_batch: None,
    };
    compile_codec(
        &CreateCodec {
            labels: Default::default(),
            name: named("unfolding_padded_event_codec"),
            wire_format: CodecWireFormat::JaqNative {
                format: CodecJaqFormat::Json,
                transformations: transformations.clone(),
            },
            schema: named("padded_event"),
            encoding_rules: Vec::new(),
        },
        padded_event_schema(),
        ResolvedCodecWireFormat::JaqNative {
            format: CodecJaqFormat::Json,
            transformations: &transformations,
        },
    )
    .expect("the unfolding padded event codec should compile")
}

/// A multi-payload schemaful batch whose combined payloads exceed Data yields `GroupFull` before
/// waiting whenever the open collector already holds rows, so the caller can flush those rows and
/// free Data for the remaining payloads.
#[nervix_primitives::test]
async fn a_multi_payload_schemaful_batch_above_data_yields_group_full_before_waiting() {
    let runtime = small_data_runtime(64);
    let codec = padded_event_codec();
    let line = runtime
        .executor()
        .held_memory()
        .line(nervix_models::HeldMemoryHolder::Ingest);
    let pad = "x".repeat(24 * 1024);
    let payloads: Vec<Vec<u8>> = (1..=4i64)
        .map(|user_id| format!(r#"{{"user_id":{user_id},"pad":"{pad}"}}"#).into_bytes())
        .collect();
    let mut collector = decoding_collector().held_in(runtime.executor());
    let mut decoding = BatchDecoding::new(
        &codec,
        payloads
            .iter()
            .map(|bytes| BatchPayload::Lent(bytes.as_slice())),
        1_024,
        RefusedPayloadBytes::Discard,
    )
    .held_in(line);

    let mut runs = Vec::new();
    let mut delivered = Vec::new();
    let mut group_fulls = 0usize;
    let flush_group = |collector: &mut IngestRouteCollector,
                       runs: &mut Vec<(usize, AckSet)>,
                       delivered: &mut Vec<Option<RuntimeValue>>| {
        accept_runs(collector, std::mem::take(runs)).expect("decoded runs are accepted");
        if let Some((_, rows)) = collector.take_pending().expect("group closes") {
            for row in 0..rows.len() {
                delivered.push(rows.batch.value(row, "user_id").expect("readable"));
            }
        }
    };
    loop {
        let event = timeout(
            Duration::from_secs(5),
            decoding.next(&runtime, runtime.executor(), &mut collector),
        )
        .await
        .expect("a batch larger than Data flushes open rows instead of waiting on them")
        .expect("the test executor admits every job");
        match event {
            DecodeEvent::Run { messages, .. } => runs.push((messages, AckSet::empty())),
            DecodeEvent::Ended { .. } => {}
            DecodeEvent::Failed { report, .. } => panic!("unexpected decode failure: {report:?}"),
            DecodeEvent::GroupFull => {
                group_fulls += 1;
                flush_group(&mut collector, &mut runs, &mut delivered);
            }
            DecodeEvent::Finished => {
                flush_group(&mut collector, &mut runs, &mut delivered);
                break;
            }
        }
    }
    assert!(
        group_fulls >= 1,
        "decoded rows held in the open collector must flush before waiting on Data"
    );
    assert_eq!(
        delivered,
        vec![
            Some(RuntimeValue::I64(1)),
            Some(RuntimeValue::I64(2)),
            Some(RuntimeValue::I64(3)),
            Some(RuntimeValue::I64(4)),
        ]
    );
    assert_eq!(runtime.executor().data_memory().refused, 0);
    assert_eq!(runtime.executor().data_memory().total_bytes, 0);
}

/// A retained payload that is already counted in `HeldMemory` (as a pause buffer keeps it) decodes
/// as accepted work without reserving its raw bytes a second time, while an oversized retained
/// payload above Data is still refused as beyond memory.
#[nervix_primitives::test]
async fn an_already_held_payload_above_half_of_data_decodes_without_double_reserving() {
    let runtime = small_data_runtime(64);
    let codec = grouped_event_codec();
    let line = runtime
        .executor()
        .held_memory()
        .line(nervix_models::HeldMemoryHolder::Ingest);

    let mut fits = br#"{"user_id":42}"#.to_vec();
    fits.resize(40 * 1024, b' ');
    let retained_hold = line.hold(fits.len().arch_into());
    let mut collector = decoding_collector().held_in(runtime.executor());
    let mut decoding = BatchDecoding::new(
        &codec,
        [BatchPayload::Lent(fits.as_slice())],
        1_024,
        RefusedPayloadBytes::Discard,
    )
    .reserving_as(nervix_execution::DataKind::Completion)
    .already_held();
    let mut runs = Vec::new();
    loop {
        let event = timeout(
            Duration::from_secs(5),
            decoding.next(&runtime, runtime.executor(), &mut collector),
        )
        .await
        .expect("an already-held payload above half of Data never waits for itself")
        .expect("the test executor admits every job");
        match event {
            DecodeEvent::Run { messages, .. } => runs.push((messages, AckSet::empty())),
            DecodeEvent::Ended { .. } => {}
            DecodeEvent::Failed { report, .. } => panic!("unexpected decode failure: {report:?}"),
            DecodeEvent::GroupFull => panic!("a single already-held payload needs no flush"),
            DecodeEvent::Finished => break,
        }
    }
    assert_eq!(runs.len(), 1);
    accept_runs(&mut collector, runs).expect("accepted");
    let (_, rows) = collector
        .take_pending()
        .expect("group closes")
        .expect("group has 1 row");
    assert_eq!(
        rows.batch.value(0, "user_id").expect("readable"),
        Some(RuntimeValue::I64(42))
    );
    drop(rows);
    drop(retained_hold);
    assert_eq!(runtime.executor().data_memory().refused, 0);

    let mut oversized = br#"{"user_id":99}"#.to_vec();
    oversized.resize(70 * 1024, b' ');
    let oversized_hold = line.hold(oversized.len().arch_into());
    let mut decoding = BatchDecoding::new(
        &codec,
        [BatchPayload::Lent(oversized.as_slice())],
        1_024,
        RefusedPayloadBytes::Discard,
    )
    .reserving_as(nervix_execution::DataKind::Completion)
    .already_held();
    let mut failed = Vec::new();
    loop {
        let event = decoding
            .next(&runtime, runtime.executor(), &mut collector)
            .await
            .expect("the test executor admits every job");
        match event {
            DecodeEvent::Failed { report, .. } => failed.push(report),
            DecodeEvent::Finished => break,
            other => panic!("oversized payload must be refused once, got {other:?}"),
        }
    }
    assert_eq!(failed.len(), 1);
    assert!(
        matches!(
            failed[0].current_context(),
            CodecError::ValueExceedsMemory { .. }
        ),
        "{:?}",
        failed[0]
    );
    drop(oversized_hold);
    assert_eq!(runtime.executor().data_memory().total_bytes, 0);
}

/// A multi-payload unfolding batch whose combined payloads exceed Data yields `GroupFull` through
/// `PayloadDecoding::next_set_yielding` whenever the open collector already holds rows, so the
/// caller flushes those rows and every payload decodes without waiting on itself.
#[nervix_primitives::test]
async fn an_unfolding_batch_above_data_yields_group_full_before_waiting() {
    let runtime = small_data_runtime(64);
    let codec = unfolding_padded_event_codec(".[]");
    let line = runtime
        .executor()
        .held_memory()
        .line(nervix_models::HeldMemoryHolder::Ingest);
    let pad = "y".repeat(12 * 1024);
    let payloads: Vec<Vec<u8>> = (1..=4i64)
        .map(|user_id| format!(r#"[{{"user_id":{user_id},"pad":"{pad}"}}]"#).into_bytes())
        .collect();
    let mut collector = decoding_collector().held_in(runtime.executor());
    let mut decoding = BatchDecoding::new(
        &codec,
        payloads
            .iter()
            .map(|bytes| BatchPayload::Lent(bytes.as_slice())),
        1_024,
        RefusedPayloadBytes::Discard,
    )
    .held_in(line);

    let mut runs = Vec::new();
    let mut delivered = Vec::new();
    let mut group_fulls = 0usize;
    let flush_group = |collector: &mut IngestRouteCollector,
                       runs: &mut Vec<(usize, AckSet)>,
                       delivered: &mut Vec<Option<RuntimeValue>>| {
        accept_runs(collector, std::mem::take(runs)).expect("decoded runs are accepted");
        if let Some((_, rows)) = collector.take_pending().expect("group closes") {
            for row in 0..rows.len() {
                delivered.push(rows.batch.value(row, "user_id").expect("readable"));
            }
        }
    };
    loop {
        let event = timeout(
            Duration::from_secs(5),
            decoding.next(&runtime, runtime.executor(), &mut collector),
        )
        .await
        .expect("unfolding batch flushes open rows instead of waiting on them")
        .expect("the test executor admits every job");
        match event {
            DecodeEvent::Run { messages, .. } => runs.push((messages, AckSet::empty())),
            DecodeEvent::Ended { .. } => {}
            DecodeEvent::Failed { report, .. } => panic!("unexpected decode failure: {report:?}"),
            DecodeEvent::GroupFull => {
                group_fulls += 1;
                flush_group(&mut collector, &mut runs, &mut delivered);
            }
            DecodeEvent::Finished => {
                flush_group(&mut collector, &mut runs, &mut delivered);
                break;
            }
        }
    }
    assert!(
        group_fulls >= 1,
        "open collector rows must flush before unfolding waits on Data"
    );
    assert_eq!(
        delivered,
        vec![
            Some(RuntimeValue::I64(1)),
            Some(RuntimeValue::I64(2)),
            Some(RuntimeValue::I64(3)),
            Some(RuntimeValue::I64(4)),
        ]
    );
    assert_eq!(runtime.executor().data_memory().refused, 0);
    assert_eq!(runtime.executor().data_memory().total_bytes, 0);
}

#[path = "entrypoint_owner_history_tests.rs"]
mod owner_history;
