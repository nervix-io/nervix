//! SQS queue emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided SQS queue plan to its connector's plan.
//! - **Depends on.** The composition path, the connector and the decided start plan.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::EmitterStartResult;
use nervix_connector_sqs::{SqsQueueEmitter, SqsQueueEmitterConfig};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, EncodedRecords},
};

const _: () = assert!(matches!(
    SqsQueueEmitter::KIND,
    nervix_models::EmitterEntityKind::Sqs(nervix_models::SqsEmitterEntity::Queue)
));

impl EmitterComposition for SqsQueueEmitterPlan {
    type Connector = SqsQueueEmitter;
    type Input = EncodedRecords;

    fn connector_plan(
        &self,
        _unit: &EmitterUnit<'_>,
        _input: &EncodedRecords,
    ) -> EmitterStartResult<SqsQueueEmitterConfig> {
        Ok(self.connector_config())
    }
}

impl SqsQueueEmitterPlan {
    pub(super) fn connector_config(&self) -> SqsQueueEmitterConfig {
        SqsQueueEmitterConfig {
            config: self.client.config.entries.clone(),
            queue: self.queue.clone(),
            send: self.send,
        }
    }
}
