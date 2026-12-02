//! MongoDB collection emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided MongoDB collection plan to its connector's plan, which writes
//!   through the client it shares.
//! - **Depends on.** The composition path, the connector and the decided start plan.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::{EmitterHost, EmitterStartResult};
use nervix_connector_mongodb::{
    MongoDbClient, MongoDbCollectionEmitter, MongoDbCollectionEmitterConfig, MongoDbConflictAction,
};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, MappedEmitter, MappedRows},
};

const _: () = assert!(matches!(
    MongoDbCollectionEmitter::KIND,
    nervix_models::EmitterEntityKind::MongoDb(nervix_models::MongoDbEmitterEntity::Collection)
));

impl MappedEmitter for MongoDbCollectionEmitterPlan {
    fn mapping(&self) -> &MappedValuesPlan {
        &self.mapping
    }
}

impl EmitterComposition for MongoDbCollectionEmitterPlan {
    type Connector = MongoDbCollectionEmitter;
    type Input = MappedRows;

    async fn host(&self, unit: &EmitterUnit<'_>) -> EmitterRuntimeResult<EmitterHost> {
        unit.host_leasing::<MongoDbClient>(&self.client, self.pool)
            .await
    }

    fn connector_plan(
        &self,
        _unit: &EmitterUnit<'_>,
        _input: &MappedRows,
    ) -> EmitterStartResult<MongoDbCollectionEmitterConfig> {
        Ok(MongoDbCollectionEmitterConfig {
            config: self.client.config.entries.clone(),
            collection: self.collection.clone(),
            conflict_action: Self::connector_conflict_action(&self.conflict_action),
            batch: self.batch,
        })
    }
}

impl MongoDbCollectionEmitterPlan {
    pub(super) fn connector_conflict_action(
        action: &nervix_models::MongoDbConflictAction,
    ) -> MongoDbConflictAction {
        match action {
            nervix_models::MongoDbConflictAction::None => MongoDbConflictAction::None,
            nervix_models::MongoDbConflictAction::DoNothing { target } => {
                MongoDbConflictAction::DoNothing {
                    target: target.clone(),
                }
            }
            nervix_models::MongoDbConflictAction::DoUpdate { target } => {
                MongoDbConflictAction::DoUpdate {
                    target: target.clone(),
                }
            }
        }
    }
}
