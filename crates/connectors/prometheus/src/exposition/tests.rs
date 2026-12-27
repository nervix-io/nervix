//! Unit and Bolero model/reference checks for [`PrometheusExpositionEmitter`].
//!
//! Layer: test harness.
//! - **Owns.** Deterministic tests and bounded Bolero reference checks of counter, gauge, and
//!   histogram semantics, per-row rejections, shared families, drop-guard unregistration, and
//!   `TextEncoder` output.
//! - **Depends on.** The production `PrometheusExpositionEmitter`, Arrow arrays, `prometheus`, and
//!   `bolero`.
//! - **Must not know.** HTTP serving, graph planning, or runtime tasks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeMap, num::NonZeroU64};

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use nervix_connector::{EmitterFinish, MappedEmitterCarrier, MappedEmitterRows};
use nervix_connector_fake::FakeEmitterHost;
use nervix_models::{
    DomainName, EmitterName, PrometheusExpositionMetric, PrometheusHistogramBuckets,
    PrometheusLabelName, PrometheusMetricKind, PrometheusMetricName, RejectedErrorClass, Timestamp,
};
use nervix_primitives::{sync::StdArc, time::Instant};
use prometheus::{Encoder as _, TextEncoder};

use super::*;

fn test_plan(
    emitter: &str,
    metric_name: &str,
    help: Option<&str>,
    kind: PrometheusMetricKind,
    max_series: u64,
    labels: &[&str],
) -> PrometheusExpositionEmitterPlan {
    PrometheusExpositionEmitterPlan {
        domain: DomainName::parse("shop").assured("valid domain"),
        emitter: EmitterName::parse(emitter).assured("valid emitter"),
        metric: PrometheusExpositionMetric {
            name: PrometheusMetricName::parse(metric_name).assured("valid metric"),
            help: help.map(str::to_owned),
            kind,
        },
        max_series: NonZeroU64::new(max_series).assured("positive max series"),
        value_column: 0,
        label_columns: labels
            .iter()
            .enumerate()
            .map(|(idx, name)| PrometheusExpositionLabelColumn {
                name: PrometheusLabelName::parse(name).assured("valid label"),
                column: idx + 1,
            })
            .collect(),
    }
}

fn render_registry(registry: &PrometheusExpositionRegistry) -> String {
    let families = registry.gather();
    let mut buffer = Vec::new();
    TextEncoder::new()
        .encode(&families, &mut buffer)
        .expect("TextEncoder encodes gathered families");
    String::from_utf8(buffer).expect("TextEncoder produces UTF-8")
}

fn int_batch(values: Vec<Option<i64>>, regions: Vec<Option<&str>>) -> RecordBatch {
    let schema = StdArc::new(Schema::new(vec![
        Field::new("value", DataType::Int64, true),
        Field::new("region", DataType::Utf8, true),
    ]));
    let value_col: ArrayRef = StdArc::new(Int64Array::from(values));
    let region_col: ArrayRef = StdArc::new(StringArray::from(regions));
    RecordBatch::try_new(schema, vec![value_col, region_col]).expect("valid batch")
}

fn float_batch(values: Vec<Option<f64>>, regions: Vec<Option<&str>>) -> RecordBatch {
    let schema = StdArc::new(Schema::new(vec![
        Field::new("value", DataType::Float64, true),
        Field::new("region", DataType::Utf8, true),
    ]));
    let value_col: ArrayRef = StdArc::new(Float64Array::from(values));
    let region_col: ArrayRef = StdArc::new(StringArray::from(regions));
    RecordBatch::try_new(schema, vec![value_col, region_col]).expect("valid batch")
}

async fn publish_all(
    emitter: &mut PrometheusExpositionEmitter,
    batch: &RecordBatch,
) -> nervix_connector::PerRecordOutcomeParts<EmitterRecordPosition> {
    let selected: Vec<usize> = (0..batch.num_rows()).collect();
    let target_columns = vec!["value".to_owned(), "region".to_owned()];
    let rows = MappedEmitterRows {
        target_columns: &target_columns,
        carriers: vec![MappedEmitterCarrier {
            batch_index: 0,
            batch,
            selected_rows: &selected,
            occurred_at: Timestamp::from_unix_nanos(0),
            acknowledgements: None,
        }],
    };
    emitter.publish(rows).await.into_parts()
}

#[nervix_primitives::test]
async fn counter_and_gauge_reject_invalid_rows_and_expose_valid_series() {
    let registry = StdArc::new(PrometheusExpositionRegistry::new());
    let host =
        EmitterHost::with_exposition_registry(FakeEmitterHost::default(), StdArc::clone(&registry));
    let mut counter = PrometheusExpositionEmitter::open(
        test_plan(
            "orders_total",
            "orders_total",
            Some("Completed orders"),
            PrometheusMetricKind::Counter,
            2,
            &["region"],
        ),
        host,
    )
    .await
    .expect("counter emitter opens");

    // Empty before first write.
    assert!(registry.gather().is_empty());

    let batch = int_batch(
        vec![Some(2), Some(-5), None, Some(3), Some(1), Some(4), Some(7)],
        vec![
            Some("us"),
            Some("us"),
            Some("us"),
            None,
            Some("eu"),
            Some("apac"),
            Some("us"),
        ],
    );
    let parts = publish_all(&mut counter, &batch).await;
    assert!(parts.infrastructure_error.is_none());
    assert_eq!(parts.delivered.len(), 3);
    assert_eq!(parts.rejected.len(), 4);
    assert_eq!(
        parts.rejected[0].error.class,
        RejectedErrorClass::Validation
    );
    assert_eq!(
        parts.rejected[1].error.class,
        RejectedErrorClass::Validation
    );
    assert_eq!(
        parts.rejected[2].error.class,
        RejectedErrorClass::Validation
    );
    assert_eq!(parts.rejected[3].error.class, RejectedErrorClass::Limit);

    let text = render_registry(&registry);
    assert!(
        text.contains("# HELP orders_total Completed orders\n"),
        "{text}"
    );
    assert!(text.contains("# TYPE orders_total counter\n"), "{text}");
    assert!(
        text.contains("orders_total{domain=\"shop\",emitter=\"orders_total\",region=\"us\"} 9\n"),
        "{text}"
    );
    assert!(
        text.contains("orders_total{domain=\"shop\",emitter=\"orders_total\",region=\"eu\"} 1\n"),
        "{text}"
    );
    assert!(!text.contains("apac"), "{text}");

    assert_eq!(
        counter.finish(Instant::now()).await.expect("finish"),
        EmitterFinish::NothingHeld
    );
    drop(counter);
    assert!(registry.gather().is_empty());

    // Reopening after drop must not hit AlreadyReg.
    let reopened = PrometheusExpositionEmitter::open_with_registry(
        test_plan(
            "orders_total",
            "orders_total",
            Some("Completed orders"),
            PrometheusMetricKind::Counter,
            2,
            &["region"],
        ),
        StdArc::clone(&registry),
    )
    .expect("reopen succeeds after drop-guard unregistration");
    drop(reopened);
}

#[nervix_primitives::test]
async fn gauge_omitted_help_and_non_finite_rejection_and_shared_family() {
    let registry = StdArc::new(PrometheusExpositionRegistry::new());
    let mut g1 = PrometheusExpositionEmitter::open_with_registry(
        test_plan(
            "g_west",
            "queue_depth",
            None,
            PrometheusMetricKind::Gauge,
            4,
            &["region"],
        ),
        StdArc::clone(&registry),
    )
    .expect("first gauge opens");
    let mut g2 = PrometheusExpositionEmitter::open_with_registry(
        test_plan(
            "g_east",
            "queue_depth",
            None,
            PrometheusMetricKind::Gauge,
            4,
            &["region"],
        ),
        StdArc::clone(&registry),
    )
    .expect("second gauge sharing family opens");

    let b1 = float_batch(
        vec![Some(10.5), Some(f64::NAN), Some(f64::INFINITY), Some(-3.25)],
        vec![Some("us"), Some("us"), Some("us"), Some("us")],
    );
    let parts1 = publish_all(&mut g1, &b1).await;
    assert_eq!(parts1.delivered.len(), 2);
    assert_eq!(parts1.rejected.len(), 2);

    let b2 = float_batch(vec![Some(42.0)], vec![Some("eu")]);
    let parts2 = publish_all(&mut g2, &b2).await;
    assert_eq!(parts2.delivered.len(), 1);

    let text = render_registry(&registry);
    assert!(!text.contains("# HELP queue_depth"), "{text}");
    assert!(text.contains("# TYPE queue_depth gauge\n"), "{text}");
    assert!(
        text.contains("queue_depth{domain=\"shop\",emitter=\"g_west\",region=\"us\"} -3.25\n"),
        "{text}"
    );
    assert!(
        text.contains("queue_depth{domain=\"shop\",emitter=\"g_east\",region=\"eu\"} 42\n"),
        "{text}"
    );

    g1.close().await.expect("close g1");
    let after_g1 = render_registry(&registry);
    assert!(!after_g1.contains("g_west"), "{after_g1}");
    assert!(after_g1.contains("g_east"), "{after_g1}");
    drop(g2);
    assert!(registry.gather().is_empty());
}

#[nervix_primitives::test]
async fn histogram_observes_rows_exposes_cumulative_buckets_sum_count_and_enforces_limits() {
    let registry = StdArc::new(PrometheusExpositionRegistry::new());
    let buckets = PrometheusHistogramBuckets::parse(vec![
        0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
    ])
    .expect("valid histogram buckets");
    let mut histogram = PrometheusExpositionEmitter::open_with_registry(
        test_plan(
            "latency",
            "latency_seconds",
            Some("Request latency in seconds"),
            PrometheusMetricKind::Histogram {
                buckets: buckets.clone(),
            },
            2,
            &["region"],
        ),
        StdArc::clone(&registry),
    )
    .expect("histogram emitter opens");

    assert!(registry.gather().is_empty());

    let batch = int_batch(
        vec![
            Some(0),
            Some(1),
            Some(3),
            Some(-2),
            None,
            Some(2),
            Some(5),
            Some(12),
        ],
        vec![
            Some("us"),
            Some("us"),
            Some("us"),
            Some("us"),
            Some("us"),
            None,
            Some("eu"),
            Some("apac"),
        ],
    );
    let parts = publish_all(&mut histogram, &batch).await;
    assert!(parts.infrastructure_error.is_none());
    assert_eq!(parts.delivered.len(), 5);
    assert_eq!(parts.rejected.len(), 3);
    assert_eq!(
        parts.rejected[0].error.class,
        RejectedErrorClass::Validation
    );
    assert_eq!(
        parts.rejected[1].error.class,
        RejectedErrorClass::Validation
    );
    assert_eq!(parts.rejected[2].error.class, RejectedErrorClass::Limit);

    let text = render_registry(&registry);
    assert!(
        text.contains("# HELP latency_seconds Request latency in seconds\n"),
        "{text}"
    );
    assert!(
        text.contains("# TYPE latency_seconds histogram\n"),
        "{text}"
    );
    assert!(
        text.contains(
            "latency_seconds_bucket{domain=\"shop\",emitter=\"latency\",region=\"us\",le=\"0.005\"\
             } 2\n"
        ),
        "{text}"
    );
    assert!(
        text.contains(
            "latency_seconds_bucket{domain=\"shop\",emitter=\"latency\",region=\"us\",le=\"1\"} \
             3\n"
        ),
        "{text}"
    );
    assert!(
        text.contains(
            "latency_seconds_bucket{domain=\"shop\",emitter=\"latency\",region=\"us\",le=\"2.5\"} \
             3\n"
        ),
        "{text}"
    );
    assert!(
        text.contains(
            "latency_seconds_bucket{domain=\"shop\",emitter=\"latency\",region=\"us\",le=\"5\"} \
             4\n"
        ),
        "{text}"
    );
    assert!(
        text.contains(
            "latency_seconds_bucket{domain=\"shop\",emitter=\"latency\",region=\"us\",le=\"+Inf\"\
             } 4\n"
        ),
        "{text}"
    );
    assert!(
        text.contains("latency_seconds_sum{domain=\"shop\",emitter=\"latency\",region=\"us\"} 2\n"),
        "{text}"
    );
    assert!(
        text.contains(
            "latency_seconds_count{domain=\"shop\",emitter=\"latency\",region=\"us\"} 4\n"
        ),
        "{text}"
    );
    assert!(
        text.contains(
            "latency_seconds_bucket{domain=\"shop\",emitter=\"latency\",region=\"eu\",le=\"2.5\"} \
             0\n"
        ),
        "{text}"
    );
    assert!(
        text.contains(
            "latency_seconds_bucket{domain=\"shop\",emitter=\"latency\",region=\"eu\",le=\"5\"} \
             1\n"
        ),
        "{text}"
    );
    assert!(
        text.contains(
            "latency_seconds_bucket{domain=\"shop\",emitter=\"latency\",region=\"eu\",le=\"+Inf\"\
             } 1\n"
        ),
        "{text}"
    );
    assert!(
        text.contains("latency_seconds_sum{domain=\"shop\",emitter=\"latency\",region=\"eu\"} 5\n"),
        "{text}"
    );
    assert!(
        text.contains(
            "latency_seconds_count{domain=\"shop\",emitter=\"latency\",region=\"eu\"} 1\n"
        ),
        "{text}"
    );
    assert!(!text.contains("apac"), "{text}");

    let float_observations = float_batch(
        vec![
            Some(0.25),
            Some(f64::NAN),
            Some(f64::INFINITY),
            Some(f64::NEG_INFINITY),
            Some(12.5),
        ],
        vec![Some("eu"), Some("eu"), Some("eu"), Some("eu"), Some("eu")],
    );
    let float_parts = publish_all(&mut histogram, &float_observations).await;
    assert_eq!(float_parts.delivered.len(), 2);
    assert_eq!(float_parts.rejected.len(), 3);
    assert!(
        float_parts
            .rejected
            .iter()
            .all(|entry| entry.error.class == RejectedErrorClass::Validation)
    );

    let after_float = render_registry(&registry);
    assert!(
        after_float.contains(
            "latency_seconds_bucket{domain=\"shop\",emitter=\"latency\",region=\"eu\",le=\"0.25\"\
             } 1\n"
        ),
        "{after_float}"
    );
    assert!(
        after_float.contains(
            "latency_seconds_bucket{domain=\"shop\",emitter=\"latency\",region=\"eu\",le=\"10\"} \
             2\n"
        ),
        "{after_float}"
    );
    assert!(
        after_float.contains(
            "latency_seconds_bucket{domain=\"shop\",emitter=\"latency\",region=\"eu\",le=\"+Inf\"\
             } 3\n"
        ),
        "{after_float}"
    );
    assert!(
        after_float.contains(
            "latency_seconds_sum{domain=\"shop\",emitter=\"latency\",region=\"eu\"} 17.75\n"
        ),
        "{after_float}"
    );
    assert!(
        after_float.contains(
            "latency_seconds_count{domain=\"shop\",emitter=\"latency\",region=\"eu\"} 3\n"
        ),
        "{after_float}"
    );

    drop(histogram);
    assert!(registry.gather().is_empty());

    // Reopening after drop must not hit AlreadyReg.
    let reopened = PrometheusExpositionEmitter::open_with_registry(
        test_plan(
            "latency",
            "latency_seconds",
            Some("Request latency in seconds"),
            PrometheusMetricKind::Histogram { buckets },
            2,
            &["region"],
        ),
        StdArc::clone(&registry),
    )
    .expect("reopen succeeds after drop-guard unregistration");
    drop(reopened);
}

#[nervix_primitives::test]
async fn histogram_shared_family_and_reserved_le_label_refusal() {
    let registry = StdArc::new(PrometheusExpositionRegistry::new());
    let buckets = PrometheusHistogramBuckets::parse(vec![0.1, 1.0, 5.0]).expect("valid buckets");

    let reserved_err = PrometheusExpositionEmitter::open_with_registry(
        test_plan(
            "bad_hist",
            "latency_seconds",
            Some("Latency"),
            PrometheusMetricKind::Histogram {
                buckets: buckets.clone(),
            },
            4,
            &["le"],
        ),
        StdArc::clone(&registry),
    );
    assert!(
        reserved_err.is_err(),
        "histogram plan with reserved 'le' label must be refused"
    );

    let mut h1 = PrometheusExpositionEmitter::open_with_registry(
        test_plan(
            "hist_west",
            "latency_seconds",
            Some("Latency"),
            PrometheusMetricKind::Histogram {
                buckets: buckets.clone(),
            },
            4,
            &["region"],
        ),
        StdArc::clone(&registry),
    )
    .expect("first histogram opens");
    let mut h2 = PrometheusExpositionEmitter::open_with_registry(
        test_plan(
            "hist_east",
            "latency_seconds",
            Some("Latency"),
            PrometheusMetricKind::Histogram { buckets },
            4,
            &["region"],
        ),
        StdArc::clone(&registry),
    )
    .expect("second histogram sharing family opens");

    let b1 = float_batch(vec![Some(0.05), Some(0.5)], vec![Some("us"), Some("us")]);
    let b2 = float_batch(vec![Some(2.5)], vec![Some("eu")]);
    assert_eq!(publish_all(&mut h1, &b1).await.delivered.len(), 2);
    assert_eq!(publish_all(&mut h2, &b2).await.delivered.len(), 1);

    let text = render_registry(&registry);
    assert_eq!(
        text.matches("# TYPE latency_seconds histogram\n").count(),
        1,
        "{text}"
    );
    assert!(
        text.contains(
            "latency_seconds_sum{domain=\"shop\",emitter=\"hist_west\",region=\"us\"} 0.55\n"
        ),
        "{text}"
    );
    assert!(
        text.contains(
            "latency_seconds_sum{domain=\"shop\",emitter=\"hist_east\",region=\"eu\"} 2.5\n"
        ),
        "{text}"
    );

    h1.close().await.expect("close h1");
    let after_h1 = render_registry(&registry);
    assert!(!after_h1.contains("hist_west"), "{after_h1}");
    assert!(after_h1.contains("hist_east"), "{after_h1}");
    drop(h2);
    assert!(registry.gather().is_empty());
}

#[derive(Debug, Clone)]
enum ReferenceSeries {
    UnsignedCounter(u64),
    FloatCounter(f64),
    Gauge(f64),
    Histogram {
        buckets: Vec<u64>,
        sample_count: u64,
        sample_sum: f64,
    },
}

impl ReferenceSeries {
    fn from_initial(row_value: RowValue, declared_bounds: &[f64]) -> Self {
        match row_value {
            RowValue::UnsignedCounter(delta) => Self::UnsignedCounter(delta),
            RowValue::FloatCounter(delta) => Self::FloatCounter(0.0 + delta),
            RowValue::Gauge(v) => Self::Gauge(v),
            RowValue::Histogram(v) => {
                let buckets = declared_bounds
                    .iter()
                    .map(|bound| u64::from(v <= *bound))
                    .collect();
                Self::Histogram {
                    buckets,
                    sample_count: 1,
                    sample_sum: 0.0 + v,
                }
            }
        }
    }

    fn apply(&mut self, row_value: RowValue, declared_bounds: &[f64]) {
        match (self, row_value) {
            (Self::UnsignedCounter(sum), RowValue::UnsignedCounter(delta)) => {
                *sum = sum.saturating_add(delta);
            }
            (Self::FloatCounter(sum), RowValue::FloatCounter(delta)) => {
                *sum += delta;
            }
            (Self::Gauge(current), RowValue::Gauge(v)) => {
                *current = v;
            }
            (
                Self::Histogram {
                    buckets,
                    sample_count,
                    sample_sum,
                },
                RowValue::Histogram(v),
            ) => {
                for (count, bound) in buckets.iter_mut().zip(declared_bounds) {
                    if v <= *bound {
                        *count += 1;
                    }
                }
                *sample_count += 1;
                *sample_sum += v;
            }
            (series, value) => panic!("mismatched reference series {series:?} and row {value:?}"),
        }
    }
}

struct ReferenceCase<'a> {
    mode: u8,
    max_series: u64,
    use_float_batch: bool,
    kind: PrometheusMetricKind,
    declared_bounds: Vec<f64>,
    row_bytes: &'a [u8],
}

struct ReferenceOutcome {
    batch: RecordBatch,
    series: BTreeMap<String, ReferenceSeries>,
    expected_delivered: usize,
    expected_rejected: usize,
}

fn decode_float_row(raw: u8) -> Option<f64> {
    match raw {
        0 => None,
        1 => Some(f64::NAN),
        2 => Some(f64::INFINITY),
        3 => Some(f64::NEG_INFINITY),
        // Non-binary decimals exercise IEEE-754 summation order bit-exactness.
        4 => Some(0.1),
        5 => Some(0.2),
        6 => Some(0.3),
        7 => Some(-0.0),
        other => Some((f64::from(other % 41) - 10.0) * 0.25),
    }
}

fn decode_reference_case(bytes: &[u8]) -> Option<ReferenceCase<'_>> {
    let &header = bytes.first()?;
    let mode = header % 3;
    let max_series = u64::from((header / 3) % 4) + 1;
    let use_float_batch = (header / 12) & 1 == 1;
    let (kind, declared_bounds, row_bytes) = match mode {
        0 => (PrometheusMetricKind::Counter, Vec::new(), &bytes[1..]),
        1 => (PrometheusMetricKind::Gauge, Vec::new(), &bytes[1..]),
        _ => {
            if bytes.len() < 3 {
                return None;
            }
            let bucket_count = (usize::from(bytes[1]) % 5) + 1;
            if bytes.len() < 2 + bucket_count {
                return None;
            }
            let mut bounds = Vec::with_capacity(bucket_count);
            let mut current = -2.0 + f64::from(bytes[2] % 9) * 0.5;
            bounds.push(if current == 0.0 { 0.0 } else { current });
            for &step_byte in &bytes[3..2 + bucket_count] {
                current += f64::from((step_byte % 16) + 1) * 0.25;
                bounds.push(if current == 0.0 { 0.0 } else { current });
            }
            let buckets = PrometheusHistogramBuckets::parse(bounds.clone())
                .assured("generated histogram bounds are finite and strictly increasing");
            (
                PrometheusMetricKind::Histogram { buckets },
                bounds,
                &bytes[2 + bucket_count..],
            )
        }
    };
    Some(ReferenceCase {
        mode,
        max_series,
        use_float_batch,
        kind,
        declared_bounds,
        row_bytes,
    })
}

fn accept_float_row(mode: u8, value: Option<f64>) -> Option<RowValue> {
    let v = value.filter(|v| v.is_finite())?;
    match mode {
        0 if v >= 0.0 => Some(RowValue::FloatCounter(v)),
        1 => Some(RowValue::Gauge(v)),
        2 => Some(RowValue::Histogram(v)),
        _ => None,
    }
}

fn accept_int_row(mode: u8, value: Option<i64>) -> Option<RowValue> {
    let v = value?;
    match mode {
        0 => u64::try_from(v).ok().map(RowValue::UnsignedCounter),
        1 => Some(RowValue::Gauge(v.approx_into())),
        _ => Some(RowValue::Histogram(v.approx_into())),
    }
}

fn build_reference_outcome(case: &ReferenceCase<'_>) -> ReferenceOutcome {
    let labels_palette = ["a", "b", "c", "d", "e"];
    let row_count = (case.row_bytes.len() / 2).min(24);
    let mut int_values = Vec::with_capacity(row_count);
    let mut float_values = Vec::with_capacity(row_count);
    let mut regions = Vec::with_capacity(row_count);
    let mut series: BTreeMap<String, ReferenceSeries> = BTreeMap::new();
    let mut expected_delivered = 0_usize;
    let mut expected_rejected = 0_usize;

    for chunk in case.row_bytes.as_chunks::<2>().0.iter().take(row_count) {
        let raw_val = chunk[0];
        let raw_lbl = chunk[1];
        let lbl =
            (raw_lbl != 0).then(|| labels_palette[usize::from(raw_lbl) % labels_palette.len()]);
        regions.push(lbl);

        let accepted_row = if case.use_float_batch {
            let val = decode_float_row(raw_val);
            float_values.push(val);
            accept_float_row(case.mode, val)
        } else {
            let val = (raw_val != 0).then(|| i64::from(raw_val % 15) - 4);
            int_values.push(val);
            accept_int_row(case.mode, val)
        };

        let Some((row_value, label)) = accepted_row.zip(lbl) else {
            expected_rejected += 1;
            continue;
        };
        let key = label.to_owned();
        if let Some(entry) = series.get_mut(&key) {
            entry.apply(row_value, &case.declared_bounds);
            expected_delivered += 1;
        } else if u64::try_from(series.len()).unwrap_or(u64::MAX) < case.max_series {
            series.insert(
                key,
                ReferenceSeries::from_initial(row_value, &case.declared_bounds),
            );
            expected_delivered += 1;
        } else {
            expected_rejected += 1;
        }
    }

    let batch = if case.use_float_batch {
        float_batch(float_values, regions)
    } else {
        int_batch(int_values, regions)
    };
    ReferenceOutcome {
        batch,
        series,
        expected_delivered,
        expected_rejected,
    }
}

fn assert_metric_matches_reference(
    metric: &prometheus::proto::Metric,
    expected: &ReferenceSeries,
    declared_bounds: &[f64],
) {
    match expected {
        ReferenceSeries::UnsignedCounter(sum) => {
            let expected_f64: f64 = (*sum).approx_into();
            assert_eq!(
                metric.get_counter().value().to_bits(),
                expected_f64.to_bits()
            );
        }
        ReferenceSeries::FloatCounter(sum) => {
            assert_eq!(metric.get_counter().value().to_bits(), sum.to_bits());
        }
        ReferenceSeries::Gauge(value) => {
            assert_eq!(metric.get_gauge().value().to_bits(), value.to_bits());
        }
        ReferenceSeries::Histogram {
            buckets,
            sample_count,
            sample_sum,
        } => {
            let hist = metric.get_histogram();
            assert_eq!(hist.get_sample_count(), *sample_count);
            assert_eq!(hist.get_sample_sum().to_bits(), sample_sum.to_bits());
            assert_eq!(hist.get_bucket().len(), declared_bounds.len());
            for (actual_bucket, (expected_bound, expected_count)) in hist
                .get_bucket()
                .iter()
                .zip(declared_bounds.iter().zip(buckets))
            {
                assert_eq!(
                    actual_bucket.upper_bound().to_bits(),
                    expected_bound.to_bits()
                );
                assert_eq!(actual_bucket.cumulative_count(), *expected_count);
            }
        }
    }
}

/// Reference check over bounded generated rows: asserts the gathered `MetricFamily` equals the
/// exact series, cumulative histogram buckets, sample counts, and bit-exact float sums computed
/// by a deterministic reference model in row order.
fn check_exposition_matches_reference(bytes: &[u8]) {
    let Some(case) = decode_reference_case(bytes) else {
        return;
    };
    let outcome = build_reference_outcome(&case);

    let registry = StdArc::new(PrometheusExpositionRegistry::new());
    let mut emitter = PrometheusExpositionEmitter::open_with_registry(
        test_plan(
            "prop_em",
            "prop_metric",
            Some("prop"),
            case.kind,
            case.max_series,
            &["region"],
        ),
        StdArc::clone(&registry),
    )
    .expect("emitter opens");
    let selected: Vec<usize> = (0..outcome.batch.num_rows()).collect();
    let target_columns = vec!["value".to_owned(), "region".to_owned()];
    let rows = MappedEmitterRows {
        target_columns: &target_columns,
        carriers: vec![MappedEmitterCarrier {
            batch_index: 0,
            batch: &outcome.batch,
            selected_rows: &selected,
            occurred_at: Timestamp::from_unix_nanos(0),
            acknowledgements: None,
        }],
    };
    let parts = emitter.publish_batch(rows).into_parts();
    assert!(parts.infrastructure_error.is_none());
    assert_eq!(parts.delivered.len(), outcome.expected_delivered);
    assert_eq!(parts.rejected.len(), outcome.expected_rejected);

    let families = registry.gather();
    if outcome.series.is_empty() {
        assert!(families.is_empty());
        return;
    }
    assert_eq!(families.len(), 1);
    let family = &families[0];
    assert_eq!(family.name(), "prop_metric");
    assert_eq!(family.help(), "prop");
    let expected_type = match case.mode {
        0 => prometheus::proto::MetricType::COUNTER,
        1 => prometheus::proto::MetricType::GAUGE,
        _ => prometheus::proto::MetricType::HISTOGRAM,
    };
    assert_eq!(family.get_field_type(), expected_type);
    assert_eq!(family.get_metric().len(), outcome.series.len());

    for metric in family.get_metric() {
        let region = metric
            .get_label()
            .iter()
            .find(|pair| pair.name() == "region")
            .expect("region label")
            .value();
        let expected = outcome
            .series
            .get(region)
            .expect("observed series in reference");
        assert_metric_matches_reference(metric, expected, &case.declared_bounds);
    }
}

#[nervix_primitives::test]
async fn alter_reregistration_changes_help_labels_kind_and_buckets_while_sibling_serves() {
    let registry = StdArc::new(PrometheusExpositionRegistry::new());
    let sibling_host = FakeEmitterHost::default();
    let mut sibling = PrometheusExpositionEmitter::open(
        test_plan(
            "sibling",
            "sibling_depth",
            Some("Sibling gauge"),
            PrometheusMetricKind::Gauge,
            10,
            &["region"],
        ),
        EmitterHost::with_exposition_registry(sibling_host.clone(), StdArc::clone(&registry)),
    )
    .await
    .expect("sibling opens");
    assert_eq!(sibling_host.exposition_series(), (0, 10));
    let sibling_batch = int_batch(vec![Some(42)], vec![Some("us")]);
    assert_eq!(
        publish_all(&mut sibling, &sibling_batch)
            .await
            .delivered
            .len(),
        1
    );
    assert_eq!(sibling_host.exposition_series(), (1, 10));

    let host = FakeEmitterHost::default();
    let mut first = PrometheusExpositionEmitter::open(
        test_plan(
            "orders_total",
            "orders_metric",
            Some("Initial help"),
            PrometheusMetricKind::Counter,
            2,
            &["region"],
        ),
        EmitterHost::with_exposition_registry(host.clone(), StdArc::clone(&registry)),
    )
    .await
    .expect("first emitter opens");
    assert_eq!(host.exposition_series(), (0, 2));

    // Active duplicate registration of the same emitter is refused.
    let duplicate = PrometheusExpositionEmitter::open_with_registry(
        test_plan(
            "orders_total",
            "orders_metric",
            Some("Initial help"),
            PrometheusMetricKind::Counter,
            2,
            &["region"],
        ),
        StdArc::clone(&registry),
    );
    assert!(duplicate.is_err());

    // Active conflicting family on the same metric name is refused.
    let conflict = PrometheusExpositionEmitter::open_with_registry(
        test_plan(
            "other_emitter",
            "orders_metric",
            Some("Different help"),
            PrometheusMetricKind::Counter,
            2,
            &["region"],
        ),
        StdArc::clone(&registry),
    );
    assert!(conflict.is_err());

    // A compatible sibling emitter sharing the same metric family merges into one MetricFamily.
    let mut compatible_sibling = PrometheusExpositionEmitter::open_with_registry(
        test_plan(
            "orders_extra",
            "orders_metric",
            Some("Initial help"),
            PrometheusMetricKind::Counter,
            2,
            &["region"],
        ),
        StdArc::clone(&registry),
    )
    .expect("compatible sibling opens on shared metric family");
    assert_eq!(
        publish_all(
            &mut compatible_sibling,
            &int_batch(vec![Some(7)], vec![Some("ca")])
        )
        .await
        .delivered
        .len(),
        1
    );

    let batch = int_batch(
        vec![Some(3), Some(4), Some(1)],
        vec![Some("us"), Some("eu"), Some("ap")],
    );
    let parts = publish_all(&mut first, &batch).await;
    assert_eq!(parts.delivered.len(), 2);
    assert_eq!(parts.rejected.len(), 1);
    assert_eq!(host.exposition_series(), (2, 2));
    let merged = registry.gather();
    let orders_family = merged
        .iter()
        .find(|family| family.name() == "orders_metric")
        .expect("merged orders_metric family");
    assert_eq!(orders_family.get_metric().len(), 3);
    drop(compatible_sibling);

    // Close unregisters immediately and resets active series count to 0 while sibling remains.
    assert_eq!(
        first.finish(Instant::now()).await.expect("finish"),
        EmitterFinish::NothingHeld
    );
    first.close().await.expect("close");
    assert_eq!(host.exposition_series(), (0, 2));
    let after_close = render_registry(&registry);
    assert!(!after_close.contains("orders_metric"), "{after_close}");
    assert!(after_close.contains("sibling_depth"), "{after_close}");

    // Re-registering the exact same metric name with a new HELP, new label name, and new kind
    // succeeds immediately on the same endpoint registry.
    let buckets = PrometheusHistogramBuckets::parse(vec![1.0, 10.0]).expect("valid buckets");
    let mut altered = PrometheusExpositionEmitter::open(
        test_plan(
            "orders_total",
            "orders_metric",
            Some("Altered histogram help"),
            PrometheusMetricKind::Histogram { buckets },
            5,
            &["status"],
        ),
        EmitterHost::with_exposition_registry(host.clone(), StdArc::clone(&registry)),
    )
    .await
    .expect("altered emitter opens on same metric name with different help, labels, and kind");
    assert_eq!(host.exposition_series(), (0, 5));

    let hist_batch = int_batch(vec![Some(5)], vec![Some("ok")]);
    assert_eq!(
        publish_all(&mut altered, &hist_batch).await.delivered.len(),
        1
    );
    assert_eq!(host.exposition_series(), (1, 5));

    let after_alter = render_registry(&registry);
    assert!(
        after_alter.contains("# HELP orders_metric Altered histogram help\n"),
        "{after_alter}"
    );
    assert!(
        after_alter.contains("# TYPE orders_metric histogram\n"),
        "{after_alter}"
    );
    assert!(
        after_alter.contains(
            "orders_metric_bucket{domain=\"shop\",emitter=\"orders_total\",status=\"ok\",le=\"10\"\
             } 1\n"
        ),
        "{after_alter}"
    );
    assert!(after_alter.contains("sibling_depth"), "{after_alter}");

    // Dropping resets reported series count back to 0 as well.
    drop(altered);
    assert_eq!(host.exposition_series(), (0, 5));
    drop(sibling);
    assert_eq!(sibling_host.exposition_series(), (0, 10));
    assert!(registry.gather().is_empty());
}

#[test]
fn bolero_prometheus_exposition_matches_reference_model() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(64)
        .for_each(check_exposition_matches_reference);
}
