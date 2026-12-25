//! Unit and Bolero model/reference checks for [`PrometheusExpositionEmitter`].
//!
//! Layer: test harness.
//! - **Owns.** Deterministic tests and bounded Bolero reference checks of counter/gauge semantics,
//!   per-row rejections, shared families, drop-guard unregistration, and `TextEncoder` output.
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
    DomainName, EmitterName, PrometheusExpositionMetric, PrometheusLabelName, PrometheusMetricKind,
    PrometheusMetricName, RejectedErrorClass, Timestamp,
};
use nervix_primitives::{sync::StdArc, time::Instant};
use prometheus::{Encoder as _, Registry, TextEncoder};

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

fn render_registry(registry: &Registry) -> String {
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
    let registry = StdArc::new(Registry::new());
    let host = FakeEmitterHost::default()
        .host()
        .with_exposition_registry(StdArc::clone(&registry));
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
    let registry = StdArc::new(Registry::new());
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

/// Reference check over bounded generated rows: asserts the gathered `MetricFamily` equals the
/// exact series and values computed by a deterministic reference model.
fn check_exposition_matches_reference(bytes: &[u8]) {
    if bytes.is_empty() {
        return;
    }
    let is_counter = bytes[0] & 1 == 0;
    let kind = if is_counter {
        PrometheusMetricKind::Counter
    } else {
        PrometheusMetricKind::Gauge
    };
    let max_series = u64::from((bytes[0] >> 1) % 4) + 1;
    let labels_palette = ["a", "b", "c", "d", "e"];
    let row_bytes = &bytes[1..];
    let row_count = (row_bytes.len() / 2).min(24);
    let mut values = Vec::with_capacity(row_count);
    let mut regions = Vec::with_capacity(row_count);
    let mut reference: BTreeMap<String, i64> = BTreeMap::new();
    let mut expected_delivered = 0_usize;
    let mut expected_rejected = 0_usize;

    for chunk in row_bytes.as_chunks::<2>().0.iter().take(row_count) {
        let raw_val = chunk[0];
        let raw_lbl = chunk[1];
        let val = if raw_val == 0 {
            None
        } else {
            // Range -4..=10
            Some(i64::from(raw_val % 15) - 4)
        };
        let lbl = if raw_lbl == 0 {
            None
        } else {
            Some(labels_palette[usize::from(raw_lbl) % labels_palette.len()])
        };
        values.push(val);
        regions.push(lbl);

        let valid_value = match val {
            None => false,
            Some(v) if is_counter => v >= 0,
            Some(_) => true,
        };
        match (valid_value, val, lbl) {
            (true, Some(v), Some(label)) => {
                let key = label.to_owned();
                if let Some(entry) = reference.get_mut(&key) {
                    if is_counter {
                        *entry += v;
                    } else {
                        *entry = v;
                    }
                    expected_delivered += 1;
                } else if u64::try_from(reference.len()).unwrap_or(u64::MAX) < max_series {
                    reference.insert(key, v);
                    expected_delivered += 1;
                } else {
                    expected_rejected += 1;
                }
            }
            _ => expected_rejected += 1,
        }
    }

    let registry = StdArc::new(Registry::new());
    let mut emitter = PrometheusExpositionEmitter::open_with_registry(
        test_plan(
            "prop_em",
            "prop_metric",
            Some("prop"),
            kind,
            max_series,
            &["region"],
        ),
        StdArc::clone(&registry),
    )
    .expect("emitter opens");
    let batch = int_batch(values, regions);
    let selected: Vec<usize> = (0..batch.num_rows()).collect();
    let target_columns = vec!["value".to_owned(), "region".to_owned()];
    let rows = MappedEmitterRows {
        target_columns: &target_columns,
        carriers: vec![MappedEmitterCarrier {
            batch_index: 0,
            batch: &batch,
            selected_rows: &selected,
            occurred_at: Timestamp::from_unix_nanos(0),
            acknowledgements: None,
        }],
    };
    let parts = emitter.publish_batch(rows).into_parts();
    assert!(parts.infrastructure_error.is_none());
    assert_eq!(parts.delivered.len(), expected_delivered);
    assert_eq!(parts.rejected.len(), expected_rejected);

    let families = registry.gather();
    if reference.is_empty() {
        assert!(families.is_empty());
    } else {
        assert_eq!(families.len(), 1);
        let family = &families[0];
        assert_eq!(family.name(), "prop_metric");
        assert_eq!(family.help(), "prop");
        let mut observed = BTreeMap::new();
        for metric in family.get_metric() {
            let region = metric
                .get_label()
                .iter()
                .find(|pair| pair.name() == "region")
                .expect("region label")
                .value()
                .to_owned();
            let observed_value = if is_counter {
                metric.get_counter().value()
            } else {
                metric.get_gauge().value()
            };
            observed.insert(region, observed_value);
        }
        let expected: BTreeMap<String, f64> = reference
            .into_iter()
            .map(|(k, v)| (k, v.approx_into()))
            .collect();
        assert_eq!(observed, expected);
    }
}

#[test]
fn bolero_prometheus_exposition_matches_reference_model() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(64)
        .for_each(check_exposition_matches_reference);
}
