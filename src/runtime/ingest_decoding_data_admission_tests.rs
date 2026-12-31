//! Whole-payload Data admission tests for `BatchDecoding`: single payloads above half of Data,
//! multi-payload schemaful and unfolding batches above Data, and already-held pause-buffer replays.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused unit tests for single-admission decoding, mid-batch open-group flushing
//!   before waiting on Data, and already-held pause-buffer decoding without double reservation.
//! - **Depends on.** The ingest grouping test fixtures and production `BatchDecoding` and
//!   `IngestRouteCollector`.
//! - **Must not know.** Connector transport loops or control-plane scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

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
