//! ZeroMQ push emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided ZeroMQ push plan to its connector's plan.
//! - **Depends on.** The composition path, the connector and the decided start plan.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::EmitterStartResult;
use nervix_connector_zeromq::{ZeroMqPushEmitter, ZeroMqPushEmitterConfig};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, EncodedRecords},
};

const _: () = assert!(matches!(
    ZeroMqPushEmitter::KIND,
    nervix_models::EmitterEntityKind::ZeroMq(nervix_models::ZeroMqEmitterEntity::Push)
));

impl EmitterComposition for ZeroMqPushEmitterPlan {
    type Connector = ZeroMqPushEmitter;
    type Input = EncodedRecords;

    fn connector_plan(
        &self,
        _unit: &EmitterUnit<'_>,
        _input: &EncodedRecords,
    ) -> EmitterStartResult<ZeroMqPushEmitterConfig> {
        Ok(self.connector_config())
    }
}

impl ZeroMqPushEmitterPlan {
    /// The resolved socket settings its connector opens with.
    fn connector_config(&self) -> ZeroMqPushEmitterConfig {
        ZeroMqPushEmitterConfig {
            config: self.client.config.entries.clone(),
        }
    }
}

#[cfg(test)]
#[path = "zeromq_properties.rs"]
mod properties;
