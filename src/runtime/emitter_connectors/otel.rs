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
    OtelExportConfig, OtelLogsEmitter, OtelLogsEmitterConfig, OtelMetricsEmitter,
    OtelMetricsEmitterConfig, OtelTracesEmitter, OtelTracesEmitterConfig,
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
            resource: self.resource.clone(),
            scope: self.scope.clone(),
            mapped_schema: input.projection.mapped_schema().clone(),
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
            metric: self.metric.clone(),
        })
    }
}
