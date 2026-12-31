//! Held-memory and buffer-sizing tests for ingest groups and multi-type record batch builders.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused unit tests verifying that open and closed ingest groups keep memory
//!   proportional to their actual rows, agree between total held memory and the ingest line, and
//!   shrink finished multi-type Arrow buffers.
//! - **Depends on.** The ingest grouping test fixtures and production `IngestRouteCollector`,
//!   `IngestHeld`, and `RuntimeRecordBatchBuilder`.
//! - **Must not know.** Connector transport loops or control-plane scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

/// A two-column `(tenant STRING, seq I64)` codec matching the small-group memory reproduction.
fn tenant_seq_codec() -> Arc<CompiledCodec> {
    let schema = Arc::new(compile_schema(&CreateSchema {
        labels: Default::default(),
        name: named("tenant_seq"),
        fields: vec![
            SchemaField {
                name: named("tenant"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            },
            SchemaField {
                name: named("seq"),
                ty: ParseAsType::I64,
                optional: false,
                sensitive: false,
            },
        ],
    }));
    compile_codec(
        &CreateCodec {
            labels: Default::default(),
            name: named("tenant_seq_codec"),
            wire_format: CodecWireFormat::Json {
                wire_schema: named("tenant_seq_wire"),
            },
            schema: named("tenant_seq"),
            encoding_rules: Vec::new(),
        },
        schema,
        ResolvedCodecWireFormat::Json(
            (&CreateWireSchema {
                labels: Default::default(),
                name: named("tenant_seq_wire"),
                strictness: Default::default(),
                fields: vec![
                    WireSchemaField {
                        name: named("tenant"),
                        ty: JsonType::String,
                        optional: false,
                    },
                    WireSchemaField {
                        name: named("seq"),
                        ty: JsonType::Integer,
                        optional: false,
                    },
                ],
            })
                .into(),
        ),
    )
    .expect("the tenant-seq codec should compile")
}

/// Closing many single-message groups with a 1,024-row group bound keeps memory proportional to
/// their actual rows, and the node total agrees with the ingest line for both open and closed
/// groups apart from Arrow's alignment and leading-offset overhead.
#[nervix_primitives::test]
async fn small_closed_ingest_groups_keep_memory_proportional_to_their_rows() {
    let runtime = Runtime::default();
    let memory = runtime.executor().held_memory().clone();
    let held_report = || {
        let report = memory.report();
        (
            report
                .bytes_of(nervix_models::HeldMemoryHolder::Ingest)
                .assured("a report lists every kind of holder"),
            report.total_bytes,
        )
    };
    let groups = 80_usize;
    let codec = tenant_seq_codec();
    let held = IngestHeld::of(runtime.executor());
    let mut collector = IngestRouteCollector::new(
        IngestMetadataProjection::none(),
        grouped_event_ingestor_metrics(),
        nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
    )
    .held_in(runtime.executor());

    let mut closed_groups = Vec::with_capacity(groups);
    for seq in 0..groups {
        let payload = format!(r#"{{"tenant":"tenant-{seq:04}","seq":{seq}}}"#);
        let (ingest_before, total_before) = held_report();
        decode_batch(&runtime, &mut collector, &codec, &[payload.as_bytes()]).await;
        accept_runs(&mut collector, vec![(1, AckSet::empty())])
            .expect("the decoded payload should be accepted");
        let (ingest_open, total_open) = held_report();
        let open_ingest_delta = ingest_open
            .checked_sub(ingest_before)
            .expect("opening a group increases the ingest line");
        let open_total_delta = total_open
            .checked_sub(total_before)
            .expect("opening a group increases total held bytes");
        assert!(open_ingest_delta > 0, "the open group holds one row");
        assert_eq!(
            open_total_delta, open_ingest_delta,
            "an open group's total and ingest line must agree"
        );

        let (_, rows) = collector
            .take_pending()
            .expect("the group must close")
            .expect("the group holds one row");
        let guard = held.hold_rows(&rows);
        let (ingest_closed, total_closed) = held_report();
        let closed_ingest_delta = ingest_closed
            .checked_sub(ingest_before)
            .expect("holding a closed group increases the ingest line");
        let closed_total_delta = total_closed
            .checked_sub(total_before)
            .expect("holding a closed group increases total held bytes");
        assert!(
            closed_total_delta <= closed_ingest_delta + 64,
            "a closed single-row group must not keep 1,024-row buffer capacity: \
             total_delta={closed_total_delta}, ingest_delta={closed_ingest_delta}"
        );
        closed_groups.push((rows, guard));
    }

    let (ingest_all, total_all) = held_report();
    assert!(
        total_all <= ingest_all + u64::try_from(groups).expect("80 fits in u64") * 64,
        "80 closed single-row groups must keep memory proportional to their rows: \
         total={total_all}, ingest={ingest_all}"
    );
    assert!(
        total_all < 4_096,
        "80 small single-row groups should hold only a few kilobytes, not ~1 MiB: \
         total={total_all}"
    );
    drop(closed_groups);
    assert_eq!(held_report(), (0, 0));
}

/// A full 1,024-row group agrees between total held memory and the ingest line both while open and
/// after closing into a claimed batch.
#[nervix_primitives::test]
async fn full_ingest_group_agrees_between_total_and_ingest_line() {
    let runtime = Runtime::default();
    let memory = runtime.executor().held_memory().clone();
    let held_report = || {
        let report = memory.report();
        (
            report
                .bytes_of(nervix_models::HeldMemoryHolder::Ingest)
                .assured("a report lists every kind of holder"),
            report.total_bytes,
        )
    };
    let codec = tenant_seq_codec();
    let held = IngestHeld::of(runtime.executor());
    let mut collector = IngestRouteCollector::new(
        IngestMetadataProjection::none(),
        grouped_event_ingestor_metrics(),
        nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
    )
    .held_in(runtime.executor());

    let row_count = 1_024_usize;
    let payloads: Vec<String> = (0..row_count)
        .map(|seq| format!(r#"{{"tenant":"tenant-{:04}","seq":{seq}}}"#, seq % 64))
        .collect();
    let slices: Vec<&[u8]> = payloads.iter().map(String::as_bytes).collect();
    decode_batch(&runtime, &mut collector, &codec, &slices).await;
    accept_runs(&mut collector, vec![(row_count, AckSet::empty())])
        .expect("all 1,024 decoded rows should be accepted");

    let (open_ingest, open_total) = held_report();
    assert_eq!(open_total, open_ingest);
    assert!(open_total > 0);

    let (_, rows) = collector
        .take_pending()
        .expect("the full group must close")
        .expect("the full group holds 1,024 rows");
    assert_eq!(rows.len(), row_count);
    assert_eq!(open_ingest, rows.batch.held_bytes());

    let guard = held.hold_rows(&rows);
    let (closed_ingest, closed_total) = held_report();
    // Closed total counts each claimed allocation once (including the 4-byte leading string offset
    // and one shared watermark buffer), while the ingest line counts carried batch bytes plus both
    // watermark columns.
    assert!(
        closed_total <= closed_ingest + 64,
        "a closed full group should not retain extra unused capacity: \
         closed_total={closed_total}, closed_ingest={closed_ingest}"
    );
    assert!(
        closed_total >= rows.batch.held_bytes(),
        "claimed total must at least cover the batch's carried bytes"
    );
    drop(guard);
    drop(rows);
    assert_eq!(held_report(), (0, 0));
}

/// Multi-type builders (including text, bytes, decimal, boolean, fixed-size arrays, variable lists,
/// optional nulls, and dropped abandoned rows) shrink down to buffers proportional to their kept
/// rows instead of retaining Arrow's 1,024-byte string/binary floors or growth slack.
#[test]
fn multi_type_small_batch_builder_keeps_compact_buffers() {
    use std::num::NonZeroU32;

    let schema = compile_schema(&CreateSchema {
        labels: Default::default(),
        name: named("multi_type_compact"),
        fields: vec![
            SchemaField {
                name: named("text"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            },
            SchemaField {
                name: named("raw"),
                ty: ParseAsType::Bytes,
                optional: true,
                sensitive: false,
            },
            SchemaField {
                name: named("flag"),
                ty: ParseAsType::Bool,
                optional: false,
                sensitive: false,
            },
            SchemaField {
                name: named("note"),
                ty: ParseAsType::String,
                optional: true,
                sensitive: false,
            },
            SchemaField {
                name: named("tags"),
                ty: ParseAsType::Vec {
                    element: Box::new(ParseAsType::String),
                },
                optional: false,
                sensitive: false,
            },
            SchemaField {
                name: named("embedding"),
                ty: ParseAsType::Array {
                    element: Box::new(ParseAsType::F32),
                    len: NonZeroU32::new(4).expect("4 is non-zero"),
                },
                optional: false,
                sensitive: false,
            },
        ],
    });

    let mut builder = schema.growing_batch_builder();
    let row_values = [
        Some(RuntimeValue::String("acme".to_string())),
        None,
        Some(RuntimeValue::Bool(true)),
        None,
        Some(RuntimeValue::Vec(vec![RuntimeValue::String(
            "t1".to_string(),
        )])),
        Some(RuntimeValue::Array(vec![
            RuntimeValue::F32(ordered_float::OrderedFloat(1.0)),
            RuntimeValue::F32(ordered_float::OrderedFloat(2.0)),
            RuntimeValue::F32(ordered_float::OrderedFloat(3.0)),
            RuntimeValue::F32(ordered_float::OrderedFloat(4.0)),
        ])),
    ];
    for value in &row_values {
        builder
            .append(value.as_ref())
            .expect("valid value must append");
    }
    builder.finish_row().expect("first row must finish");
    // Start a second row and abandon it to cover the post-filter shrink path too.
    builder
        .append(Some(&RuntimeValue::String("discarded".to_string())))
        .expect("partial row field must append");
    builder.abandon_row();

    let batch = builder.finish().expect("builder must finish");
    assert_eq!(batch.batch().num_rows(), 1);
    let mut backings = crate::runtime_schema::ArrowBackings::default();
    backings.include_batch(batch.batch());
    let allocated = backings.bytes();
    assert!(
        allocated < 512,
        "a single-row multi-type batch must not retain 1,024-byte text/binary floors or growth \
         slack: allocated={allocated}, carried={}",
        batch.held_bytes()
    );
}
