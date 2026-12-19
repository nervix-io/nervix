//! HTTP request emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided HTTP request plan to its connector's plan: its client's
//!   resolved settings, the request head its statement fixes and the cluster's header bounds when
//!   the connector opens.
//! - **Depends on.** The composition path, the connector, the decided start plan and the node's
//!   cluster parameters.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::{EmitterHost, EmitterStartResult};
use nervix_connector_http::{HttpRequestEmitter, HttpRequestEmitterConfig, HttpRequestHead};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, EncodedRequests},
};

const _: () = assert!(matches!(
    HttpRequestEmitter::KIND,
    nervix_models::EmitterEntityKind::Http(nervix_models::HttpEmitterEntity::Request)
));

impl EmitterComposition for HttpRequestEmitterPlan {
    type Connector = HttpRequestEmitter;
    type Input = EncodedRequests;

    async fn host(&self, unit: &EmitterUnit<'_>) -> EmitterRuntimeResult<EmitterHost> {
        unit.context
            .emitter_host_with_client_places(&self.client.name, self.max_requests)
            .await
    }

    fn connector_plan(
        &self,
        unit: &EmitterUnit<'_>,
        _input: &EncodedRequests,
    ) -> EmitterStartResult<HttpRequestEmitterConfig> {
        Ok(HttpRequestEmitterConfig {
            config: self.client.config.entries.clone(),
            head: HttpRequestHead {
                method: self.method.clone(),
                target: self.target.clone(),
                headers: self.headers.clone(),
            },
            responses: self.responses.clone(),
            header_limits: unit
                .context
                .runtime
                .cluster_parameters()
                .http_header_limits(),
        })
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "http_properties.rs"]
mod properties;
