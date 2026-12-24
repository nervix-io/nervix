//! MySQL table emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided MySQL table plan to its connector's plan, which writes
//!   through the pool its client shares.
//! - **Depends on.** The composition path, the connector and the decided start plan.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::{EmitterHost, EmitterStartResult, MappedSqlDecimal};
use nervix_connector_mysql::{
    MySqlConflictAction, MySqlPool, MySqlTableEmitter, MySqlTableEmitterConfig,
};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, MappedEmitter, MappedRows},
};

const _: () = assert!(matches!(
    MySqlTableEmitter::KIND,
    nervix_models::EmitterEntityKind::MySql(nervix_models::MySqlEmitterEntity::Table)
));

impl MappedEmitter for MySqlTableEmitterPlan {
    fn mapping(&self) -> &MappedValuesPlan {
        &self.mapping
    }
}

impl EmitterComposition for MySqlTableEmitterPlan {
    type Connector = MySqlTableEmitter;
    type Input = MappedRows;

    async fn host(&self, unit: &EmitterUnit<'_>) -> EmitterRuntimeResult<EmitterHost> {
        unit.host_leasing::<MySqlPool>(&self.client, self.pool)
            .await
    }

    fn connector_plan(
        &self,
        _unit: &EmitterUnit<'_>,
        input: &MappedRows,
    ) -> EmitterStartResult<MySqlTableEmitterConfig> {
        Ok(self.connector_config(MappedSqlDecimal::in_schema(
            input.projection.mapped_schema(),
        )))
    }
}

impl MySqlTableEmitterPlan {
    pub(super) fn connector_config(
        &self,
        decimals: Vec<MappedSqlDecimal>,
    ) -> MySqlTableEmitterConfig {
        let conflict_action = match self.conflict_action {
            nervix_models::MySqlConflictAction::None => MySqlConflictAction::None,
            nervix_models::MySqlConflictAction::DoNothing => MySqlConflictAction::DoNothing,
            nervix_models::MySqlConflictAction::DoUpdate => MySqlConflictAction::DoUpdate,
        };
        MySqlTableEmitterConfig {
            table: self.table.clone(),
            columns: self.mapping.columns.clone(),
            decimals,
            conflict_action,
            batch: self.batch,
        }
    }
}
