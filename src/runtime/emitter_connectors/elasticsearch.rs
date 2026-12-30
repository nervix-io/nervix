//! Elasticsearch index emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Handing the decided index, request places and Arrow projection to its connector.
//! - **Depends on.** The shared composition, the start plan and the connector.
//! - **Must not know.** Bulk protocol, relay routing or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "composes the index emitter")
)]

use nervix_connector::{EmitterHost, EmitterStartResult};
use nervix_connector_elasticsearch::{ElasticsearchIndexEmitter, ElasticsearchIndexEmitterConfig};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, MappedEmitter, MappedRows},
};

impl MappedEmitter for ElasticsearchIndexEmitterPlan {
    fn mapping(&self) -> &MappedValuesPlan {
        &self.mapping
    }
}

impl EmitterComposition for ElasticsearchIndexEmitterPlan {
    type Connector = ElasticsearchIndexEmitter;
    type Input = MappedRows;

    async fn host(&self, unit: &EmitterUnit<'_>) -> EmitterRuntimeResult<EmitterHost> {
        unit.context
            .emitter_host_with_client_places(&self.client.name, Some(self.max_requests))
            .await
    }

    fn connector_plan(
        &self,
        _unit: &EmitterUnit<'_>,
        input: &MappedRows,
    ) -> EmitterStartResult<ElasticsearchIndexEmitterConfig> {
        Ok(ElasticsearchIndexEmitterConfig {
            client: self.client.config.clone(),
            index: self.index.clone(),
            projection: input.projection.mapped_schema().clone(),
            document_id: self.document_id,
            batch: self.batch,
        })
    }
}
