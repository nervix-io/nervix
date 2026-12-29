//! BigQuery table emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided BigQuery table plan to its connector's plan, over the
//!   projected Arrow schema of its mapped columns.
//! - **Depends on.** The composition path, the connector and the decided start plan.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::{EmitterHost, EmitterStartResult};
use nervix_connector_bigquery::{BigQueryTableEmitter, BigQueryTableEmitterConfig};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, MappedEmitter, MappedRowWrites},
};

const _: () = assert!(matches!(
    BigQueryTableEmitter::KIND,
    nervix_models::EmitterEntityKind::BigQuery(nervix_models::BigQueryEmitterEntity::Table)
));

impl MappedEmitter for BigQueryTableEmitterPlan {
    fn mapping(&self) -> &MappedValuesPlan {
        &self.mapping
    }
}

impl EmitterComposition for BigQueryTableEmitterPlan {
    type Connector = BigQueryTableEmitter;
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
    ) -> EmitterStartResult<BigQueryTableEmitterConfig> {
        Ok(self.connector_config(input.projection.value_schema()))
    }
}

impl BigQueryTableEmitterPlan {
    /// The plan the connector opens with: the client's entries in their order, the table, the
    /// mapped Arrow schema, and the `BATCH` limits every append keeps to.
    pub(super) fn connector_config(
        &self,
        mapped_schema: nervix_primitives::sync::StdArc<arrow_schema::Schema>,
    ) -> BigQueryTableEmitterConfig {
        BigQueryTableEmitterConfig {
            config: self.client.config.entries.clone(),
            table: self.table.clone(),
            target_columns: self.mapping.columns.clone(),
            mapped_schema,
            batch: self.batch,
        }
    }
}
