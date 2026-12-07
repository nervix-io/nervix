//! Redis Pub/Sub emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided Redis Pub/Sub plan to its connector's plan, which publishes
//!   through the command pool its client shares.
//! - **Depends on.** The composition path, the connector and the decided start plan.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::{EmitterHost, EmitterStartResult};
use nervix_connector_redis::{RedisCommandPool, RedisPubSubEmitter, RedisPubSubEmitterConfig};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, EncodedRecords},
};

const _: () = assert!(matches!(
    RedisPubSubEmitter::KIND,
    nervix_models::EmitterEntityKind::Redis(nervix_models::RedisEmitterEntity::PubSub)
));

impl EmitterComposition for RedisPubSubEmitterPlan {
    type Connector = RedisPubSubEmitter;
    type Input = EncodedRecords;

    async fn host(&self, unit: &EmitterUnit<'_>) -> EmitterRuntimeResult<EmitterHost> {
        unit.host_leasing::<RedisCommandPool>(&self.client, self.pool)
            .await
    }

    fn connector_plan(
        &self,
        _unit: &EmitterUnit<'_>,
        _input: &EncodedRecords,
    ) -> EmitterStartResult<RedisPubSubEmitterConfig> {
        Ok(RedisPubSubEmitterConfig {
            channel: self.channel.clone(),
        })
    }
}
