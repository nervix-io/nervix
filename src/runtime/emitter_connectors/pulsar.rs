//! Pulsar topic emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided Pulsar topic plan to its connector's plan.
//! - **Depends on.** The composition path, the conversion of a declared broker publication, the
//!   connector and the decided start plan.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::EmitterStartResult;
use nervix_connector_pulsar::{PulsarTopicEmitter, PulsarTopicEmitterConfig};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, EncodedRecords},
};

const _: () = assert!(matches!(
    PulsarTopicEmitter::KIND,
    nervix_models::EmitterEntityKind::Pulsar(nervix_models::PulsarEmitterEntity::Topic)
));

impl PulsarTopicEmitterPlan {
    /// The plan its connector opens with.
    fn connector_config(&self) -> PulsarTopicEmitterConfig {
        PulsarTopicEmitterConfig {
            config: self.client.config.entries.clone(),
            topic: self.topic.clone(),
            mode: self.publication.connector_mode(),
            partition_from_branch: self.partition_from_branch,
        }
    }
}

impl EmitterComposition for PulsarTopicEmitterPlan {
    type Connector = PulsarTopicEmitter;
    type Input = EncodedRecords;

    fn connector_plan(
        &self,
        _unit: &EmitterUnit<'_>,
        _input: &EncodedRecords,
    ) -> EmitterStartResult<PulsarTopicEmitterConfig> {
        Ok(self.connector_config())
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "pulsar_properties.rs"]
mod properties;
