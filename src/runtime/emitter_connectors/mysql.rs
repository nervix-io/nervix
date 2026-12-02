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

use nervix_connector::{EmitterHost, EmitterStartResult};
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
        _input: &MappedRows,
    ) -> EmitterStartResult<MySqlTableEmitterConfig> {
        Ok(MySqlTableEmitterConfig {
            table: self.table.clone(),
            conflict_action: Self::connector_conflict_action(&self.conflict_action),
            batch: self.batch,
        })
    }
}

impl MySqlTableEmitterPlan {
    pub(super) fn connector_conflict_action(
        action: &nervix_models::MySqlConflictAction,
    ) -> MySqlConflictAction {
        match action {
            nervix_models::MySqlConflictAction::None => MySqlConflictAction::None,
            nervix_models::MySqlConflictAction::DoNothing => MySqlConflictAction::DoNothing,
            nervix_models::MySqlConflictAction::DoUpdate => MySqlConflictAction::DoUpdate,
        }
    }
}
