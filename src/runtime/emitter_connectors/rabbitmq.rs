//! RabbitMQ queue and exchange emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided RabbitMQ queue and exchange plans to their connectors' plans.
//! - **Depends on.** The composition path, the connector and the decided start plan.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::EmitterStartResult;
use nervix_connector_rabbitmq::{
    RabbitMqExchangeEmitter, RabbitMqExchangeEmitterConfig, RabbitMqQueueEmitter,
    RabbitMqQueueEmitterConfig,
};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, EncodedRecords},
};

const _: () = assert!(matches!(
    RabbitMqQueueEmitter::KIND,
    nervix_models::EmitterEntityKind::RabbitMq(nervix_models::RabbitMqEmitterEntity::Queue)
));

const _: () = assert!(matches!(
    RabbitMqExchangeEmitter::KIND,
    nervix_models::EmitterEntityKind::RabbitMq(nervix_models::RabbitMqEmitterEntity::Exchange)
));

impl EmitterComposition for RabbitMqQueueEmitterPlan {
    type Connector = RabbitMqQueueEmitter;
    type Input = EncodedRecords;

    fn connector_plan(
        &self,
        _unit: &EmitterUnit<'_>,
        _input: &EncodedRecords,
    ) -> EmitterStartResult<RabbitMqQueueEmitterConfig> {
        Ok(self.connector_config())
    }
}

impl RabbitMqQueueEmitterPlan {
    pub(super) fn connector_config(&self) -> RabbitMqQueueEmitterConfig {
        RabbitMqQueueEmitterConfig {
            config: self.client.config.entries.clone(),
            queue: self.queue.clone(),
            mode: self.publication.connector_mode(),
        }
    }
}

impl EmitterComposition for RabbitMqExchangeEmitterPlan {
    type Connector = RabbitMqExchangeEmitter;
    type Input = EncodedRecords;

    fn connector_plan(
        &self,
        _unit: &EmitterUnit<'_>,
        _input: &EncodedRecords,
    ) -> EmitterStartResult<RabbitMqExchangeEmitterConfig> {
        Ok(self.connector_config())
    }
}

impl RabbitMqExchangeEmitterPlan {
    pub(super) fn connector_config(&self) -> RabbitMqExchangeEmitterConfig {
        RabbitMqExchangeEmitterConfig {
            config: self.client.config.entries.clone(),
            exchange: self.exchange.clone(),
            mode: self.publication.connector_mode(),
        }
    }
}
