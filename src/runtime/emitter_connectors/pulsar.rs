//! Pulsar topic emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided Pulsar topic plan to its connector's plan.
//! - **Depends on.** The composition path, the connector and the decided start plan.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector_pulsar::{PulsarTopicEmitter, PulsarTopicEmitterConfig};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, EncodedRecords},
};

const _: () = assert!(matches!(
    PulsarTopicEmitter::KIND,
    nervix_models::EmitterEntityKind::Pulsar(nervix_models::PulsarEmitterEntity::Topic)
));

impl EmitterComposition for PulsarTopicEmitterPlan {
    type Connector = PulsarTopicEmitter;
    type Input = EncodedRecords;

    fn connector_plan(
        &self,
        _unit: &EmitterUnit<'_>,
        _input: &EncodedRecords,
    ) -> PulsarTopicEmitterConfig {
        PulsarTopicEmitterConfig {
            config: self.client.config.entries.clone(),
            topic: self.topic.clone(),
            mode: self.mode,
            partition_from_branch: self.partition_from_branch,
        }
    }
}
