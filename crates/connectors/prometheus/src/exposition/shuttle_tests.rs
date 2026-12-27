//! Shuttle concurrency checks over the production [`PrometheusExpositionEmitter`].
//!
//! Layer: test harness.
//! - **Owns.** Interleaving checks of snapshot publication on first-series creation racing scrapes,
//!   and collector unregistration racing scrapes.
//! - **Depends on.** The production `PrometheusExpositionEmitter`, `nervix-model-harness`, and
//!   `nervix-primitives`.
//! - **Must not know.** HTTP routing, graph planning, or runtime tasks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::BTreeMap,
    future::Future,
    num::NonZeroU64,
    pin::pin,
    task::{Context, Poll, Waker},
};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use nervix_connector::{EmitterFinish, MappedEmitterCarrier, MappedEmitterRows};
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{
    DomainName, EmitterName, PrometheusExpositionMetric, PrometheusLabelName, PrometheusMetricKind,
    PrometheusMetricName, Timestamp,
};
use nervix_primitives::{
    sync::{
        StdArc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::Instant,
};

use super::*;

const JOINS: &str = "Shuttle fails the execution when a model thread panics";

fn plan(kind: PrometheusMetricKind) -> PrometheusExpositionEmitterPlan {
    PrometheusExpositionEmitterPlan {
        domain: DomainName::parse("shuttle_domain").assured("valid domain"),
        emitter: EmitterName::parse("shuttle_emitter").assured("valid emitter"),
        metric: PrometheusExpositionMetric {
            name: PrometheusMetricName::parse("shuttle_orders").assured("valid metric"),
            help: Some("Shuttle test metric".to_owned()),
            kind,
        },
        max_series: NonZeroU64::new(8).assured("positive max series"),
        value_column: 0,
        label_columns: vec![PrometheusExpositionLabelColumn {
            name: PrometheusLabelName::parse("region").assured("valid label"),
            column: 1,
        }],
    }
}

fn batch_of(rows: &[(&str, i64)]) -> RecordBatch {
    let schema = StdArc::new(Schema::new(vec![
        Field::new("value", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
    ]));
    let values: ArrayRef = StdArc::new(Int64Array::from(
        rows.iter().map(|(_, v)| *v).collect::<Vec<_>>(),
    ));
    let regions: ArrayRef = StdArc::new(StringArray::from(
        rows.iter().map(|(r, _)| *r).collect::<Vec<_>>(),
    ));
    RecordBatch::try_new(schema, vec![values, regions]).expect("valid batch")
}

fn gather_series(registry: &PrometheusExpositionRegistry) -> BTreeMap<String, f64> {
    let mut series = BTreeMap::new();
    for family in registry.gather() {
        for metric in family.get_metric() {
            let region = metric
                .get_label()
                .iter()
                .find(|pair| pair.name() == "region")
                .expect("region label")
                .value()
                .to_owned();
            let value = if family.get_field_type() == prometheus::proto::MetricType::COUNTER {
                metric.get_counter().value()
            } else {
                metric.get_gauge().value()
            };
            series.insert(region, value);
        }
    }
    series
}

#[test]
fn shuttle_scrape_interleaved_with_writes_and_first_series_never_observes_partial_snapshot() {
    check_interleavings(|| {
        let registry = StdArc::new(PrometheusExpositionRegistry::new());
        let mut emitter = PrometheusExpositionEmitter::open_with_registry(
            plan(PrometheusMetricKind::Gauge),
            StdArc::clone(&registry),
        )
        .expect("emitter opens");

        let scraper_registry = StdArc::clone(&registry);
        let scraper = thread::spawn(move || {
            let mut snapshots = Vec::with_capacity(3);
            for _ in 0..3 {
                snapshots.push(gather_series(&scraper_registry));
            }
            snapshots
        });

        let target_columns = vec!["value".to_owned(), "region".to_owned()];
        // First write introduces two new label sets atomically in one snapshot publication.
        let batch1 = batch_of(&[("us", 10), ("eu", 20)]);
        let sel1 = [0_usize, 1];
        let rows1 = MappedEmitterRows {
            target_columns: &target_columns,
            carriers: vec![MappedEmitterCarrier {
                batch_index: 0,
                batch: &batch1,
                selected_rows: &sel1,
                occurred_at: Timestamp::from_unix_nanos(0),
                acknowledgements: None,
            }],
        };
        let parts1 = emitter.publish_batch(rows1).into_parts();
        assert_eq!(parts1.delivered.len(), 2);

        // Second write updates existing series in place and introduces a third series.
        let batch2 = batch_of(&[("us", 30), ("apac", 40)]);
        let sel2 = [0_usize, 1];
        let rows2 = MappedEmitterRows {
            target_columns: &target_columns,
            carriers: vec![MappedEmitterCarrier {
                batch_index: 1,
                batch: &batch2,
                selected_rows: &sel2,
                occurred_at: Timestamp::from_unix_nanos(0),
                acknowledgements: None,
            }],
        };
        let parts2 = emitter.publish_batch(rows2).into_parts();
        assert_eq!(parts2.delivered.len(), 2);

        let snapshots = scraper.join().expect(JOINS);
        for snap in snapshots {
            // Every observed snapshot must be either empty (pre-batch1), {us, eu} (post-batch1),
            // or {us, eu, apac} (post-batch2) — never a partial new-series publication or an
            // uninitialized zero gauge!
            if snap.is_empty() {
                continue;
            }
            assert!(
                snap.contains_key("us") && snap.contains_key("eu"),
                "{snap:?}"
            );
            assert!(snap["us"] == 10.0 || snap["us"] == 30.0, "{snap:?}");
            assert_eq!(snap["eu"], 20.0, "{snap:?}");
            if let Some(&apac) = snap.get("apac") {
                assert_eq!(apac, 40.0, "{snap:?}");
                assert_eq!(snap["us"], 30.0, "{snap:?}");
            }
        }
    });
}

#[test]
fn shuttle_unregistration_racing_scrape_never_exposes_ended_emitter_family() {
    check_interleavings(|| {
        let registry = StdArc::new(PrometheusExpositionRegistry::new());
        let mut emitter = PrometheusExpositionEmitter::open_with_registry(
            plan(PrometheusMetricKind::Counter),
            StdArc::clone(&registry),
        )
        .expect("emitter opens");

        let target_columns = vec!["value".to_owned(), "region".to_owned()];
        let batch = batch_of(&[("us", 5)]);
        let sel = [0_usize];
        let rows = MappedEmitterRows {
            target_columns: &target_columns,
            carriers: vec![MappedEmitterCarrier {
                batch_index: 0,
                batch: &batch,
                selected_rows: &sel,
                occurred_at: Timestamp::from_unix_nanos(0),
                acknowledgements: None,
            }],
        };
        let parts = emitter.publish_batch(rows).into_parts();
        assert_eq!(parts.delivered.len(), 1);

        let collect_detached = emitter.collect_detached_family();
        let ended = StdArc::new(AtomicBool::new(false));
        let scraper_ended = StdArc::clone(&ended);
        let scraper_registry = StdArc::clone(&registry);
        let scraper = thread::spawn(move || {
            let already_ended = scraper_ended.load(Ordering::Acquire);
            let detached_family = collect_detached();
            let registry_families = scraper_registry.gather();
            if already_ended {
                assert!(
                    detached_family.is_none(),
                    "scrape started after emitter ended must not observe detached family: \
                     {detached_family:?}"
                );
                assert!(
                    registry_families.is_empty(),
                    "scrape started after emitter ended must not observe registry family: \
                     {registry_families:?}"
                );
            }
            // Any family observed while racing teardown must be complete (value == 5.0).
            for family in detached_family.into_iter().chain(registry_families) {
                assert_eq!(family.name(), "shuttle_orders");
                assert_eq!(family.get_metric().len(), 1);
                assert_eq!(family.get_metric()[0].get_counter().value(), 5.0);
            }
        });

        drop(emitter);
        ended.store(true, Ordering::Release);

        scraper.join().expect(JOINS);
        assert!(registry.gather().is_empty());
    });
}

fn poll_ready<F: Future>(future: F) -> F::Output {
    let mut cx = Context::from_waker(Waker::noop());
    match pin!(future).poll(&mut cx) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("exposition lifecycle step must resolve without suspending"),
    }
}

#[test]
fn shuttle_drain_finish_close_and_alter_reregister_racing_scrape_never_exposes_stale_or_duplicate_family()
 {
    check_interleavings(|| {
        let registry = StdArc::new(PrometheusExpositionRegistry::new());
        let mut old_emitter = PrometheusExpositionEmitter::open_with_registry(
            plan(PrometheusMetricKind::Counter),
            StdArc::clone(&registry),
        )
        .expect("old emitter opens");

        let target_columns = vec!["value".to_owned(), "region".to_owned()];
        let batch1 = batch_of(&[("us", 5)]);
        let sel1 = [0_usize];
        let rows1 = MappedEmitterRows {
            target_columns: &target_columns,
            carriers: vec![MappedEmitterCarrier {
                batch_index: 0,
                batch: &batch1,
                selected_rows: &sel1,
                occurred_at: Timestamp::from_unix_nanos(0),
                acknowledgements: None,
            }],
        };
        assert_eq!(
            old_emitter
                .publish_batch(rows1)
                .into_parts()
                .delivered
                .len(),
            1
        );

        let closed = StdArc::new(AtomicBool::new(false));
        let scraper_closed = StdArc::clone(&closed);
        let scraper_registry = StdArc::clone(&registry);
        let scraper = thread::spawn(move || {
            for _ in 0..3 {
                let after_close = scraper_closed.load(Ordering::Acquire);
                let families = scraper_registry.gather();
                assert!(
                    families.len() <= 1,
                    "registry must never expose duplicate copies of a family: {families:?}"
                );
                if let Some(family) = families.into_iter().next() {
                    assert_eq!(family.name(), "shuttle_orders");
                    assert_eq!(
                        family.get_metric().len(),
                        1,
                        "re-registered emitter must never double-expose series: {family:?}"
                    );
                    if after_close {
                        // Once the old emitter closed, any visible family must be the new gauge.
                        assert_eq!(
                            family.get_field_type(),
                            prometheus::proto::MetricType::GAUGE
                        );
                        assert_eq!(family.get_metric()[0].get_gauge().value(), 99.0);
                    }
                }
            }
        });

        let finish_outcome =
            poll_ready(old_emitter.finish(Instant::now())).expect("finish succeeds");
        assert_eq!(finish_outcome, EmitterFinish::NothingHeld);
        poll_ready(old_emitter.close()).expect("close succeeds");
        closed.store(true, Ordering::Release);

        let mut replacement = PrometheusExpositionEmitter::open_with_registry(
            PrometheusExpositionEmitterPlan {
                metric: PrometheusExpositionMetric {
                    name: PrometheusMetricName::parse("shuttle_orders").assured("valid metric"),
                    help: Some("Replacement gauge".to_owned()),
                    kind: PrometheusMetricKind::Gauge,
                },
                ..plan(PrometheusMetricKind::Gauge)
            },
            StdArc::clone(&registry),
        )
        .expect("replacement emitter registers on the same metric name after close");

        let batch2 = batch_of(&[("us", 99)]);
        let sel2 = [0_usize];
        let rows2 = MappedEmitterRows {
            target_columns: &target_columns,
            carriers: vec![MappedEmitterCarrier {
                batch_index: 1,
                batch: &batch2,
                selected_rows: &sel2,
                occurred_at: Timestamp::from_unix_nanos(0),
                acknowledgements: None,
            }],
        };
        assert_eq!(
            replacement
                .publish_batch(rows2)
                .into_parts()
                .delivered
                .len(),
            1
        );

        scraper.join().expect(JOINS);
        let final_families = registry.gather();
        assert_eq!(final_families.len(), 1);
        assert_eq!(
            final_families[0].get_field_type(),
            prometheus::proto::MetricType::GAUGE
        );
        assert_eq!(final_families[0].get_metric()[0].get_gauge().value(), 99.0);
        drop(replacement);
        assert!(registry.gather().is_empty());
    });
}
