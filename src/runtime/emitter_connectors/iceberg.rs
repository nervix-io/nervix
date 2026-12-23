//! Iceberg table emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided Iceberg table plan to its connector's plan, over the schema
//!   its mapped columns have.
//! - **Depends on.** The composition path, the connector and the decided start plan.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::EmitterStartResult;
use nervix_connector_iceberg::{
    IcebergCommitPolicy, IcebergTableEmitter, IcebergTableEmitterConfig,
};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, MappedEmitter, MappedRows},
};

const _: () = assert!(matches!(
    IcebergTableEmitter::KIND,
    nervix_models::EmitterEntityKind::Iceberg(nervix_models::IcebergEmitterEntity::Table)
));

impl MappedEmitter for IcebergTableEmitterPlan {
    fn mapping(&self) -> &MappedValuesPlan {
        &self.mapping
    }
}

impl EmitterComposition for IcebergTableEmitterPlan {
    type Connector = IcebergTableEmitter;
    type Input = MappedRows;

    fn connector_plan(
        &self,
        unit: &EmitterUnit<'_>,
        input: &MappedRows,
    ) -> EmitterStartResult<IcebergTableEmitterConfig> {
        Ok(IcebergTableEmitterConfig {
            backend: self.backend,
            storage_config: self.storage.config.entries.clone(),
            catalog_name: self.catalog.name.as_str().to_string(),
            catalog_config: self.catalog.config.entries.clone(),
            namespace: self.namespace.clone(),
            table: self.table.clone(),
            location: self.location.clone(),
            mapped_schema: input.projection.value_schema(),
            batch: self.batch,
            commit: self.commit.connector_policy(),
            writer: unit.context.emitter.as_str().to_string(),
            staging_removal_hold: unit
                .context
                .runtime
                .inner
                .fault_injection
                .iceberg_staging_removal_hold(&unit.context.emitter),
        })
    }
}

impl IcebergCommitPlan {
    pub(super) fn connector_policy(self) -> IcebergCommitPolicy {
        IcebergCommitPolicy {
            interval: self.interval,
            max_size: self.max_size.get(),
        }
    }
}
