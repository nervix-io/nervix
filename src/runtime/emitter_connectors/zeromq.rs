//! ZeroMQ push emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided ZeroMQ push plan to its connector's plan, with the node's
//!   listener accept retry delay.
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
        unit: &EmitterUnit<'_>,
        _input: &EncodedRecords,
    ) -> EmitterStartResult<ZeroMqPushEmitterConfig> {
        Ok(self.connector_config(unit.context.runtime.listener_accept_retry_delay()))
    }
}

impl ZeroMqPushEmitterPlan {
    /// The resolved socket settings its connector opens with, and how long its listening socket
    /// waits after an accept failed for a reason of its own, the node's.
    fn connector_config(&self, accept_retry_delay: std::time::Duration) -> ZeroMqPushEmitterConfig {
        ZeroMqPushEmitterConfig {
            config: self.client.config.entries.clone(),
            accept_retry_delay,
        }
    }
}

#[cfg(test)]
#[path = "zeromq_properties.rs"]
mod properties;
