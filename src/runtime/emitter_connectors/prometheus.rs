//! Prometheus exposition emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided Prometheus exposition plan to its connector's plan and
//!   handing over the endpoint's exposition registry through the emitter host handle.
//! - **Depends on.** The composition path, the Prometheus connector and the decided start plan.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::Report;
use nervix_connector::{EmitterConnector as _, EmitterHost, EmitterStartResult};
use nervix_connector_prometheus::{
    PrometheusExpositionEmitter, PrometheusExpositionEmitterPlan, PrometheusExpositionLabelColumn,
};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, MappedEmitter, MappedRows},
};

const _: () = assert!(matches!(
    PrometheusExpositionEmitter::KIND,
    nervix_models::EmitterEntityKind::Prometheus(
        nervix_models::PrometheusEmitterEntity::Exposition
    )
));

impl MappedEmitter for PrometheusExpositionStartPlan {
    fn mapping(&self) -> &MappedValuesPlan {
        &self.mapping
    }
}

impl EmitterComposition for PrometheusExpositionStartPlan {
    type Connector = PrometheusExpositionEmitter;
    type Input = MappedRows;

    async fn host(&self, unit: &EmitterUnit<'_>) -> EmitterRuntimeResult<EmitterHost> {
        let Some(registry) = unit.context.exposition_registry.clone() else {
            return Err(
                Report::new(EmitterRuntimeError::InvalidConnectorConfig).attach_printable(format!(
                    "PROMETHEUS endpoint '{}' is not instantiated in domain '{}'",
                    self.endpoint.as_str(),
                    unit.context.domain.as_str()
                )),
            );
        };
        Ok(EmitterHost::with_exposition_registry(
            unit.context.clone(),
            registry,
        ))
    }

    fn connector_plan(
        &self,
        unit: &EmitterUnit<'_>,
        _input: &MappedRows,
    ) -> EmitterStartResult<PrometheusExpositionEmitterPlan> {
        Ok(self.connector_config(&unit.context.domain, &unit.context.emitter))
    }
}

impl PrometheusExpositionStartPlan {
    pub(super) fn connector_config(
        &self,
        domain: &DomainName,
        emitter: &EmitterName,
    ) -> PrometheusExpositionEmitterPlan {
        let label_columns = self
            .label_names
            .iter()
            .enumerate()
            .map(|(index, name)| PrometheusExpositionLabelColumn {
                name: name.clone(),
                column: index + 1,
            })
            .collect();
        PrometheusExpositionEmitterPlan {
            domain: domain.clone(),
            emitter: emitter.clone(),
            metric: self.metric.clone(),
            max_series: self.max_series,
            value_column: 0,
            label_columns,
        }
    }
}

/// Resolves the endpoint's Prometheus exposition registry when `connector` is a Prometheus
/// exposition emitter.
pub(in crate::runtime) fn resolve_exposition_registry(
    connector: &EmitterConnectorPlan,
    endpoint_routes: &HashMap<EndpointName, EndpointRoute>,
) -> Option<StdArc<nervix_connector_prometheus::PrometheusExpositionRegistry>> {
    let EmitterConnectorPlan::Prometheus(PrometheusEmitterPlan::Exposition(exposition)) = connector
    else {
        return None;
    };
    match endpoint_routes.get(&exposition.endpoint) {
        Some(route) => route.kind.prometheus_registry().cloned(),
        None => None,
    }
}
