//! OpenTelemetry logs, traces and metrics emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided OpenTelemetry export plans to their connectors' plans, over
//!   the schema their mapped columns have.
//! - **Depends on.** The composition path, the connector and the decided start plan.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::EmitterStartResult;
use nervix_connector_otel::{
    OtelAggregationTemporality, OtelExportConfig, OtelLiteral, OtelLogsEmitter,
    OtelLogsEmitterConfig, OtelMetric, OtelMetricKind, OtelMetricsEmitter,
    OtelMetricsEmitterConfig, OtelResourceAttribute, OtelScope, OtelTracesEmitter,
    OtelTracesEmitterConfig,
};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, MappedEmitter, MappedRowRequests},
};

const _: () = assert!(matches!(
    OtelMetricsEmitter::KIND,
    nervix_models::EmitterEntityKind::Otel(nervix_models::OtelEmitterEntity::Metrics)
));

const _: () = assert!(matches!(
    OtelTracesEmitter::KIND,
    nervix_models::EmitterEntityKind::Otel(nervix_models::OtelEmitterEntity::Traces)
));

const _: () = assert!(matches!(
    OtelLogsEmitter::KIND,
    nervix_models::EmitterEntityKind::Otel(nervix_models::OtelEmitterEntity::Logs)
));

impl OtelExportPlan {
    /// The export every signal shares, over the columns `input` maps.
    fn export_config(&self, input: &MappedRowRequests) -> OtelExportConfig {
        OtelExportConfig {
            config: self.client.config.entries.clone(),
            batch: self.batch,
            values: self.values.clone(),
            attributes: self.attributes.clone(),
            resource: self
                .resource
                .iter()
                .map(OtelResourcePlan::connector_attribute)
                .collect(),
            scope: self.scope.as_ref().map(Self::connector_scope),
            mapped_schema: input.projection.mapped_schema().clone(),
        }
    }

    pub(super) fn connector_scope(scope: &nervix_models::OtelScope) -> OtelScope {
        OtelScope {
            name: scope.name.clone(),
            version: scope.version.clone(),
        }
    }
}

impl OtelResourcePlan {
    pub(super) fn connector_attribute(&self) -> OtelResourceAttribute {
        OtelResourceAttribute {
            key: self.key.clone(),
            value: self.value.connector_literal(),
        }
    }
}

impl OtelResourceValue {
    fn connector_literal(&self) -> OtelLiteral {
        match self {
            Self::I64(value) => OtelLiteral::I64(*value),
            Self::F64(value) => OtelLiteral::F64(*value),
            Self::Bool(value) => OtelLiteral::Bool(*value),
            Self::String(value) => OtelLiteral::String(value.clone()),
            Self::Array(items) => {
                OtelLiteral::Array(items.iter().map(Self::connector_literal).collect())
            }
            Self::Null => OtelLiteral::Null,
        }
    }
}

impl OtelMetricsEmitterPlan {
    pub(super) fn connector_metric(metric: &nervix_models::OtelMetric) -> OtelMetric {
        fn temporality(
            value: nervix_models::OtelAggregationTemporality,
        ) -> OtelAggregationTemporality {
            match value {
                nervix_models::OtelAggregationTemporality::Delta => {
                    OtelAggregationTemporality::Delta
                }
                nervix_models::OtelAggregationTemporality::Cumulative => {
                    OtelAggregationTemporality::Cumulative
                }
            }
        }
        let kind = match metric.kind {
            nervix_models::OtelMetricKind::Gauge => OtelMetricKind::Gauge,
            nervix_models::OtelMetricKind::Sum {
                monotonic,
                temporality: value,
            } => OtelMetricKind::Sum {
                monotonic,
                temporality: temporality(value),
            },
            nervix_models::OtelMetricKind::Histogram { temporality: value } => {
                OtelMetricKind::Histogram {
                    temporality: temporality(value),
                }
            }
        };
        OtelMetric {
            name: metric.name.clone(),
            unit: metric.unit.clone(),
            description: metric.description.clone(),
            kind,
        }
    }
}

impl MappedEmitter for OtelLogsEmitterPlan {
    fn mapping(&self) -> &MappedValuesPlan {
        &self.export.mapping
    }
}

impl EmitterComposition for OtelLogsEmitterPlan {
    type Connector = OtelLogsEmitter;
    type Input = MappedRowRequests;

    fn connector_plan(
        &self,
        _unit: &EmitterUnit<'_>,
        input: &MappedRowRequests,
    ) -> EmitterStartResult<OtelLogsEmitterConfig> {
        Ok(OtelLogsEmitterConfig {
            export: self.export.export_config(input),
        })
    }
}

impl MappedEmitter for OtelTracesEmitterPlan {
    fn mapping(&self) -> &MappedValuesPlan {
        &self.export.mapping
    }
}

impl EmitterComposition for OtelTracesEmitterPlan {
    type Connector = OtelTracesEmitter;
    type Input = MappedRowRequests;

    fn connector_plan(
        &self,
        _unit: &EmitterUnit<'_>,
        input: &MappedRowRequests,
    ) -> EmitterStartResult<OtelTracesEmitterConfig> {
        Ok(OtelTracesEmitterConfig {
            export: self.export.export_config(input),
        })
    }
}

impl MappedEmitter for OtelMetricsEmitterPlan {
    fn mapping(&self) -> &MappedValuesPlan {
        &self.export.mapping
    }
}

impl EmitterComposition for OtelMetricsEmitterPlan {
    type Connector = OtelMetricsEmitter;
    type Input = MappedRowRequests;

    fn connector_plan(
        &self,
        _unit: &EmitterUnit<'_>,
        input: &MappedRowRequests,
    ) -> EmitterStartResult<OtelMetricsEmitterConfig> {
        Ok(OtelMetricsEmitterConfig {
            export: self.export.export_config(input),
            metric: Self::connector_metric(&self.metric),
        })
    }
}
