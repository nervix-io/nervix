//! Kafka topic emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided Kafka topic plan to its connector's plan.
//! - **Depends on.** The composition path, the conversion of a declared broker publication, the
//!   connector and the decided start plan.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::EmitterStartResult;
use nervix_connector_kafka::{KafkaTopicEmitter, KafkaTopicEmitterConfig};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, EncodedRecords},
};

const _: () = assert!(matches!(
    KafkaTopicEmitter::KIND,
    nervix_models::EmitterEntityKind::Kafka(nervix_models::KafkaEmitterEntity::Topic)
));

impl KafkaTopicEmitterPlan {
    /// The plan its connector opens with.
    fn connector_config(&self) -> KafkaTopicEmitterConfig {
        KafkaTopicEmitterConfig {
            config: self.client.config.entries.clone(),
            topic: self.topic.clone(),
            mode: self.publication.connector_mode(),
            partition_from_branch: self.partition_from_branch,
        }
    }
}

impl EmitterComposition for KafkaTopicEmitterPlan {
    type Connector = KafkaTopicEmitter;
    type Input = EncodedRecords;

    fn connector_plan(
        &self,
        _unit: &EmitterUnit<'_>,
        _input: &EncodedRecords,
    ) -> EmitterStartResult<KafkaTopicEmitterConfig> {
        Ok(self.connector_config())
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "kafka_properties.rs"]
mod properties;
