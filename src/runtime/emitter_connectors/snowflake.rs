//! Snowflake table emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided Snowflake table plan to its connector's plan.
//! - **Depends on.** The composition path, the connector and the decided start plan.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::{EmitterHost, EmitterStartResult};
use nervix_connector_snowflake::{SnowflakeTableEmitter, SnowflakeTableEmitterConfig};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, MappedEmitter, MappedRowWrites},
};

const _: () = assert!(matches!(
    SnowflakeTableEmitter::KIND,
    nervix_models::EmitterEntityKind::Snowflake(nervix_models::SnowflakeEmitterEntity::Table)
));

impl MappedEmitter for SnowflakeTableEmitterPlan {
    fn mapping(&self) -> &MappedValuesPlan {
        &self.mapping
    }
}

impl EmitterComposition for SnowflakeTableEmitterPlan {
    type Connector = SnowflakeTableEmitter;
    type Input = MappedRowWrites;

    async fn host(&self, unit: &EmitterUnit<'_>) -> EmitterRuntimeResult<EmitterHost> {
        unit.context
            .emitter_host_with_client_places(&self.client.name, Some(self.max_requests))
            .await
    }

    fn connector_plan(
        &self,
        _unit: &EmitterUnit<'_>,
        input: &MappedRowWrites,
    ) -> EmitterStartResult<SnowflakeTableEmitterConfig> {
        Ok(self.connector_config(input.projection.mapped_schema().clone()))
    }
}

impl SnowflakeTableEmitterPlan {
    /// The plan the connector opens with: the client's entries in their order, the table, the type
    /// of every mapped column and the `BATCH` limits every insert keeps to.
    pub(super) fn connector_config(
        &self,
        mapped: arrow_schema::SchemaRef,
    ) -> SnowflakeTableEmitterConfig {
        SnowflakeTableEmitterConfig {
            config: self.client.config.entries.clone(),
            table: self.table.clone(),
            mapped,
            batch: self.batch,
        }
    }
}
