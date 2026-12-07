//! HTTP request emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided HTTP request plan to its connector's plan.
//! - **Depends on.** The composition path, the connector and the decided start plan.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::{EmitterHost, EmitterStartResult};
use nervix_connector_http::{HttpRequestEmitter, HttpRequestEmitterConfig};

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
        _unit: &EmitterUnit<'_>,
        _input: &EncodedRequests,
    ) -> EmitterStartResult<HttpRequestEmitterConfig> {
        Ok(HttpRequestEmitterConfig {
            config: self.client.config.entries.clone(),
        })
    }
}
