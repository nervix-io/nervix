//! Validation of `PROMETHEUS EXPOSITION EMITTER` contract rules and domain-wide family consistency.
//!
//! Layer: test harness.
//!
//! - **Owns.** Unit tests verifying that `PROMETHEUS EXPOSITION EMITTER` enforces metric family
//!   consistency across emitters sharing a metric name in one domain, rejects empty `HELP` text,
//!   and rejects reserved label names even when constructed directly as a Model.
//! - **Depends on.** Connector validation and the registry test fixtures.
//! - **Must not know.** How the Prometheus exposition emitter publishes metrics at runtime.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::{
    EmitterBody, EmitterEntity, EmitterValueMapping, PrometheusEmitter,
    PrometheusExpositionEmitter, PrometheusExpositionMetric, PrometheusHistogramBuckets,
    PrometheusMetricKind, PrometheusMetricName,
};

use super::*;
use crate::registry::test_fixtures::{emitter, named};

#[test]
fn prometheus_exposition_enforces_family_consistency_and_contract_rules() {
    let domain: DomainName = named("validation");
    let expression =
        |text: &str| nervix_plexus::parse_expression(text).expect("the case expression parses");
    let make_emitter = |name: &str,
                        metric_name: &str,
                        help: Option<&str>,
                        kind: PrometheusMetricKind,
                        labels: &[&str]| {
        let Model::Emitter(mut model) = emitter(name, "orders", "json", "kafka_client") else {
            panic!("test_fixtures::emitter returns Model::Emitter");
        };
        model.body = EmitterBody::Values;
        model.connector = Box::new(EmitterEntity::Prometheus(PrometheusEmitter::Exposition(
            PrometheusExpositionEmitter {
                endpoint: named("metrics_ep"),
                metric: PrometheusExpositionMetric {
                    name: PrometheusMetricName::parse(metric_name).expect("valid metric name"),
                    help: help.map(str::to_owned),
                    kind,
                },
                max_series: std::num::NonZeroU64::new(100).expect("positive max series"),
                values: vec![EmitterValueMapping {
                    column: "value".to_owned(),
                    expression: expression("1"),
                }],
                labels: labels
                    .iter()
                    .map(|label| EmitterValueMapping {
                        column: (*label).to_owned(),
                        expression: expression("input.region"),
                    })
                    .collect(),
            },
        )));
        model
    };

    let first = make_emitter(
        "orders_a",
        "orders_total",
        Some("Completed orders"),
        PrometheusMetricKind::Counter,
        &["region", "status"],
    );
    let mut models = ModelIndex::new();
    models.insert(Model::Emitter(first));

    // Same family with matching kind, HELP, and label-name set (different order) is accepted.
    let compatible = make_emitter(
        "orders_b",
        "orders_total",
        Some("Completed orders"),
        PrometheusMetricKind::Counter,
        &["status", "region"],
    );
    validate_emitter_publishing_contract(
        &domain,
        &ModelName::from(&compatible.name),
        &models,
        &compatible,
    )
    .expect("compatible second emitter sharing a family is accepted");

    // Conflicting kind, HELP, or label names must be refused with PrometheusMetricFamilyMismatch.
    for conflicting in [
        make_emitter(
            "orders_kind",
            "orders_total",
            Some("Completed orders"),
            PrometheusMetricKind::Gauge,
            &["region", "status"],
        ),
        make_emitter(
            "orders_help",
            "orders_total",
            Some("Different help"),
            PrometheusMetricKind::Counter,
            &["region", "status"],
        ),
        make_emitter(
            "orders_labels",
            "orders_total",
            Some("Completed orders"),
            PrometheusMetricKind::Counter,
            &["region"],
        ),
    ] {
        let error = validate_emitter_publishing_contract(
            &domain,
            &ModelName::from(&conflicting.name),
            &models,
            &conflicting,
        )
        .expect_err("conflicting family declaration must be refused");
        assert!(
            matches!(
                error.current_context(),
                RegistryError::PrometheusMetricFamilyMismatch { .. }
            ),
            "expected PrometheusMetricFamilyMismatch, got {error:?}"
        );
    }

    // Empty HELP and reserved label names are refused even if constructed directly as a Model.
    let empty_help = make_emitter(
        "orders_empty_help",
        "other_metric",
        Some(""),
        PrometheusMetricKind::Gauge,
        &[],
    );
    let error = validate_emitter_publishing_contract(
        &domain,
        &ModelName::from(&empty_help.name),
        &models,
        &empty_help,
    )
    .expect_err("empty HELP must be refused");
    assert!(matches!(
        error.current_context(),
        RegistryError::InvalidConnectorDeclaration {
            issue: ConnectorDeclarationIssue::EmptyPrometheusHelp,
            ..
        }
    ));

    let reserved_label = make_emitter(
        "orders_reserved_label",
        "other_metric",
        None,
        PrometheusMetricKind::Gauge,
        &["domain"],
    );
    let error = validate_emitter_publishing_contract(
        &domain,
        &ModelName::from(&reserved_label.name),
        &models,
        &reserved_label,
    )
    .expect_err("reserved domain label must be refused");
    assert!(matches!(
        error.current_context(),
        RegistryError::InvalidConnectorDeclaration {
            issue: ConnectorDeclarationIssue::InvalidPrometheusLabelName { .. },
            ..
        }
    ));

    // Histogram family agreement: identical buckets pass; differing buckets or kind fail;
    // 'le' label is refused on histograms (while still permitted on counters/gauges).
    let latency_buckets =
        PrometheusHistogramBuckets::parse(vec![0.05, 0.25, 1.0]).expect("valid buckets");
    let latency_first = make_emitter(
        "latency_a",
        "latency_seconds",
        Some("Request latency"),
        PrometheusMetricKind::Histogram {
            buckets: latency_buckets.clone(),
        },
        &["route"],
    );
    models.insert(Model::Emitter(latency_first));

    let latency_compatible = make_emitter(
        "latency_b",
        "latency_seconds",
        Some("Request latency"),
        PrometheusMetricKind::Histogram {
            buckets: latency_buckets,
        },
        &["route"],
    );
    validate_emitter_publishing_contract(
        &domain,
        &ModelName::from(&latency_compatible.name),
        &models,
        &latency_compatible,
    )
    .expect("compatible second histogram emitter sharing a family is accepted");

    let latency_other_buckets = make_emitter(
        "latency_mismatch_buckets",
        "latency_seconds",
        Some("Request latency"),
        PrometheusMetricKind::Histogram {
            buckets: PrometheusHistogramBuckets::parse(vec![0.1, 1.0]).expect("valid buckets"),
        },
        &["route"],
    );
    let error = validate_emitter_publishing_contract(
        &domain,
        &ModelName::from(&latency_other_buckets.name),
        &models,
        &latency_other_buckets,
    )
    .expect_err("mismatched histogram buckets must be refused");
    assert!(
        matches!(
            error.current_context(),
            RegistryError::PrometheusMetricFamilyMismatch { reason, .. }
                if reason.contains("buckets")
        ),
        "expected histogram bucket mismatch, got {error:?}"
    );

    let histogram_le_label = make_emitter(
        "latency_le_label",
        "other_latency_seconds",
        None,
        PrometheusMetricKind::Histogram {
            buckets: PrometheusHistogramBuckets::parse(vec![0.1, 1.0]).expect("valid buckets"),
        },
        &["le"],
    );
    let error = validate_emitter_publishing_contract(
        &domain,
        &ModelName::from(&histogram_le_label.name),
        &models,
        &histogram_le_label,
    )
    .expect_err("reserved le label on histogram must be refused");
    assert!(matches!(
        error.current_context(),
        RegistryError::InvalidConnectorDeclaration {
            issue: ConnectorDeclarationIssue::ReservedPrometheusHistogramLabel { .. },
            ..
        }
    ));

    let counter_le_label = make_emitter(
        "counter_le_label",
        "counter_with_le",
        None,
        PrometheusMetricKind::Counter,
        &["le"],
    );
    validate_emitter_publishing_contract(
        &domain,
        &ModelName::from(&counter_le_label.name),
        &models,
        &counter_le_label,
    )
    .expect("'le' remains allowed on non-histogram emitters");
}
