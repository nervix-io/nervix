//! Kafka emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Opening the Kafka connector and pairing it with its prepared host input.
//! - **Depends on.** Its connector engine, typed plan, host context and input preparation.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::EmitterConnector as _;

use super::*;

const _: () = assert!(matches!(
    KafkaTopicEmitter::KIND,
    nervix_models::EmitterEntityKind::Kafka(nervix_models::KafkaEmitterEntity::Topic)
));

impl EmitterConnectorStarter {
    pub(super) async fn kafka(
        connector: &KafkaTopicEmitterPlan,
        context: &EmitterConnectorContext,
        codec: Option<&Arc<CompiledCodec>>,
        label: &str,
        batch: Option<EmitterBatchPolicy>,
    ) -> EmitterRuntimeResult<Box<dyn EmitterConnector>> {
        #[cfg(feature = "testing")]
        if let Some(topic) = context
            .runtime
            .inner
            .fault_injection
            .fake_emitter_topic(&context.emitter)
        {
            use nervix_connector_fake::{FakeEmitter, PublishAnswer, PublishScript, Records};

            let fake =
                FakeEmitter::<Records>::new(PublishScript::Repeat(PublishAnswer::ConfirmAll))
                    .with_provisioned_topic(topic);
            let opened = FakeEmitter::open(fake, context.emitter_host()).await;
            return Self::record(label, codec, batch, opened);
        }
        let opened = Self::record(
            label,
            codec,
            batch,
            KafkaTopicEmitter::open(
                KafkaTopicEmitterConfig {
                    config: connector.client.config.entries.clone(),
                    topic: connector.topic.clone(),
                    mode: connector.mode,
                    partition_from_branch: connector.partition_from_branch,
                },
                context.emitter_host(),
            )
            .await,
        )?;
        Ok(opened)
    }
}
