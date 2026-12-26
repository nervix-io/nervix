//! MQTT topic emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided MQTT topic plan to its connector's plan, under the emitter's
//!   retry policy and the domain-qualified identity its client connects with.
//! - **Depends on.** The composition path, the connector and the decided start plan.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::EmitterStartResult;
use nervix_connector_mqtt::{
    MqttDefaultClientId, MqttPublishingMode, MqttTopicEmitter, MqttTopicEmitterConfig,
};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, EncodedRecords},
};

const _: () = assert!(matches!(
    MqttTopicEmitter::KIND,
    nervix_models::EmitterEntityKind::Mqtt(nervix_models::MqttEmitterEntity::Topic)
));

impl EmitterComposition for MqttTopicEmitterPlan {
    type Connector = MqttTopicEmitter;
    type Input = EncodedRecords;

    fn connector_plan(
        &self,
        unit: &EmitterUnit<'_>,
        _input: &EncodedRecords,
    ) -> EmitterStartResult<MqttTopicEmitterConfig> {
        Ok(MqttTopicEmitterConfig {
            config: self.client.config.entries.clone(),
            topic: self.topic.clone(),
            mode: self.publication.connector_mode(),
            retry_policy: unit
                .plan
                .reopen_policy
                .retry_policy()
                .assured("MQTT TOPIC emitters declare a MODE retry policy"),
            retry_settings: unit.context.runtime.inner.connector_host.retry,
            default_client_id: MqttDefaultClientId::for_emitter(
                &unit.context.domain,
                &unit.context.emitter,
            ),
        })
    }
}

impl MqttPublication {
    pub(super) fn connector_mode(self) -> MqttPublishingMode {
        match self {
            Self::Qos0 => MqttPublishingMode::Qos0,
            Self::Qos1(confirmation) => {
                MqttPublishingMode::Qos1(confirmation.connector_confirmation())
            }
            Self::Qos2(confirmation) => {
                MqttPublishingMode::Qos2(confirmation.connector_confirmation())
            }
        }
    }
}
