//! ClickHouse table emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided ClickHouse table plan to its connector's plan.
//! - **Depends on.** The composition path, the connector and the decided start plan.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::EmitterStartResult;
use nervix_connector_clickhouse::{ClickHouseTableEmitter, ClickHouseTableEmitterConfig};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, MappedEmitter, MappedRows},
};

const _: () = assert!(matches!(
    ClickHouseTableEmitter::KIND,
    nervix_models::EmitterEntityKind::ClickHouse(nervix_models::ClickHouseEmitterEntity::Table)
));

impl MappedEmitter for ClickHouseTableEmitterPlan {
    fn mapping(&self) -> &MappedValuesPlan {
        &self.mapping
    }
}

impl EmitterComposition for ClickHouseTableEmitterPlan {
    type Connector = ClickHouseTableEmitter;
    type Input = MappedRows;

    fn connector_plan(
        &self,
        _unit: &EmitterUnit<'_>,
        _input: &MappedRows,
    ) -> EmitterStartResult<ClickHouseTableEmitterConfig> {
        Ok(self.connector_config())
    }
}

impl ClickHouseTableEmitterPlan {
    /// The plan the connector opens with: the client's entries in their order, the table and the
    /// `BATCH` limits every insert keeps to.
    pub(super) fn connector_config(&self) -> ClickHouseTableEmitterConfig {
        ClickHouseTableEmitterConfig {
            config: self.client.config.entries.clone(),
            table: self.table.clone(),
            batch: self.batch,
        }
    }
}
