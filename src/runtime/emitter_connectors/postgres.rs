//! Postgres table emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided Postgres table plan to its connector's plan, which writes
//!   through the pool its client shares.
//! - **Depends on.** The composition path, the connector and the decided start plan.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::{EmitterHost, EmitterStartResult};
use nervix_connector_postgres::{PostgresPool, PostgresTableEmitter, PostgresTableEmitterConfig};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, MappedEmitter, MappedRows},
};

const _: () = assert!(matches!(
    PostgresTableEmitter::KIND,
    nervix_models::EmitterEntityKind::Postgres(nervix_models::PostgresEmitterEntity::Table)
));

impl MappedEmitter for PostgresTableEmitterPlan {
    fn mapping(&self) -> &MappedValuesPlan {
        &self.mapping
    }
}

impl EmitterComposition for PostgresTableEmitterPlan {
    type Connector = PostgresTableEmitter;
    type Input = MappedRows;

    async fn host(&self, unit: &EmitterUnit<'_>) -> EmitterRuntimeResult<EmitterHost> {
        unit.host_leasing::<PostgresPool>(&self.client, self.pool)
            .await
    }

    fn connector_plan(
        &self,
        _unit: &EmitterUnit<'_>,
        _input: &MappedRows,
    ) -> EmitterStartResult<PostgresTableEmitterConfig> {
        Ok(PostgresTableEmitterConfig {
            table: self.table.clone(),
            conflict_action: self.conflict_action.clone(),
            batch: self.batch,
        })
    }
}
