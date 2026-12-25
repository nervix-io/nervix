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

use nervix_connector::{EmitterHost, EmitterStartResult, MappedSqlDecimal};
use nervix_connector_postgres::{
    PostgresConflictAction, PostgresPool, PostgresTableEmitter, PostgresTableEmitterConfig,
};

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
        input: &MappedRows,
    ) -> EmitterStartResult<PostgresTableEmitterConfig> {
        Ok(self.connector_config(MappedSqlDecimal::in_schema(
            input.projection.mapped_schema(),
        )))
    }
}

impl PostgresTableEmitterPlan {
    pub(super) fn connector_config(
        &self,
        decimals: Vec<MappedSqlDecimal>,
    ) -> PostgresTableEmitterConfig {
        let conflict_action = match &self.conflict_action {
            nervix_models::PostgresConflictAction::None => PostgresConflictAction::None,
            nervix_models::PostgresConflictAction::DoNothing { target } => {
                PostgresConflictAction::DoNothing {
                    target: target.clone(),
                }
            }
            nervix_models::PostgresConflictAction::DoUpdate { target } => {
                PostgresConflictAction::DoUpdate {
                    target: target.clone(),
                }
            }
        };
        PostgresTableEmitterConfig {
            table: self.table.clone(),
            columns: self.mapping.columns.clone(),
            decimals,
            conflict_action,
            batch: self.batch,
        }
    }
}
