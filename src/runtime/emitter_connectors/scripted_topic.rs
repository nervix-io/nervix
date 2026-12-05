//! The scripted Kafka topic a scenario puts in the place of the one an emitter names.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Composing the scripted emitter that publishes to a scenario's provisioned topic,
//!   through the path that composes a Kafka emitter.
//! - **Depends on.** The shared test injector, the composition path and the scripted connectors.
//! - **Must not know.** A Kafka driver, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the topic a scenario scripts for one emitter")
)]

use nervix_connector::EmitterStartResult;
use nervix_connector_fake::{FakeEmitter, ProvisionedTopic, PublishAnswer, PublishScript, Records};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, EncodedRecords},
};

/// The start plan of an emitter whose Kafka topic a scenario scripts.
pub(super) struct ScriptedKafkaTopic(ProvisionedTopic);

impl ScriptedKafkaTopic {
    /// The topic a scenario scripts for the emitter of `context`, where it scripts one.
    pub(super) fn of(context: &EmitterConnectorContext) -> Option<Self> {
        let topic = context
            .runtime
            .inner
            .fault_injection
            .fake_emitter_topic(&context.emitter)?;
        Some(Self(topic))
    }
}

impl EmitterComposition for ScriptedKafkaTopic {
    type Connector = FakeEmitter<Records>;
    type Input = EncodedRecords;

    fn connector_plan(
        &self,
        _unit: &EmitterUnit<'_>,
        _input: &EncodedRecords,
    ) -> EmitterStartResult<FakeEmitter<Records>> {
        Ok(
            FakeEmitter::new(PublishScript::Repeat(PublishAnswer::ConfirmAll))
                .with_provisioned_topic(self.0.clone()),
        )
    }
}
