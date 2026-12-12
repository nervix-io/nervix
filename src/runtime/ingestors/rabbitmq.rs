//! RabbitMQ queue ingestor composition from its typed start plan.
//!
//! Layer: data plane.
//!
//! - **Owns.** Converting the decided RabbitMQ queue plan to its connector's plan, whose consumer
//!   prefetches what the declared delivery mode keeps unacknowledged.
//! - **Depends on.** The composition path, the RabbitMQ connector and the decided start plan.
//! - **Must not know.** The AMQP driver, channel lifecycle, Plexus parsing, registry validation, or
//!   placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::ResultExt as _;
use nervix_connector::{
    IngestorAckPolicy, IngestorConnector as _, IngestorHost, ResolvedClientConfig,
};
use nervix_connector_rabbitmq::{
    RabbitMqConsumerMode, RabbitMqQueueIngestor, RabbitMqQueueIngestorError,
    RabbitMqQueueIngestorPlan,
};

use super::{
    super::*,
    IngestorStartError,
    composition::{BrokerLoop, ComposedUnit, IngestorComposition},
};
use crate::registry::BrokerAcknowledgement;

const _: () = assert!(matches!(
    RabbitMqQueueIngestor::KIND,
    nervix_models::IngestorEntityKind::RabbitMq(nervix_models::RabbitMqIngestorEntity::Queue)
));

impl IngestorComposition for RabbitMqQueueIngestorStartPlan {
    type Connector = RabbitMqQueueIngestor;
    type Loop = BrokerLoop;
    type Client = ResolvedClientConfig;

    fn instances(&self) -> NonZeroU64 {
        self.instances
    }

    fn acknowledgement(&self) -> IngestorAckPolicy {
        match self.acknowledgement {
            Some(policy) => policy.host_policy(),
            None => IngestorAckPolicy::None,
        }
    }

    async fn connector_plan(
        self,
        unit: &ComposedUnit<'_>,
        client: ResolvedClientConfig,
        _host: &IngestorHost,
    ) -> error_stack::Result<RabbitMqQueueIngestorPlan, IngestorStartError> {
        let consumer_mode = self
            .consumer_mode(&client.entries)
            .change_context_lazy(|| unit.ingestor.initialize_failure())?;
        Ok(RabbitMqQueueIngestorPlan::new(
            client.entries,
            self.queue,
            unit.ingestor.name.as_str().to_string(),
            consumer_mode,
        ))
    }
}

impl RabbitMqQueueIngestorStartPlan {
    /// The consumer the delivery mode asks for: under `NO ACK`, a window of deliveries the client's
    /// ingestor settings size; otherwise the prefetch window the mode keeps unacknowledged.
    fn consumer_mode(
        &self,
        config: &[nervix_models::ClientConfigEntry],
    ) -> error_stack::Result<RabbitMqConsumerMode, RabbitMqQueueIngestorError> {
        match self.acknowledgement {
            None => RabbitMqConsumerMode::no_ack(config),
            Some(BrokerAcknowledgement::Sequential { .. }) => Ok(RabbitMqConsumerMode::Ack {
                prefetch: std::num::NonZeroU16::MIN,
            }),
            Some(BrokerAcknowledgement::Parallel { max, .. }) => {
                Ok(RabbitMqConsumerMode::Ack { prefetch: max })
            }
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "verifies the declared RabbitMQ delivery plan")
)]
#[path = "rabbitmq_properties.rs"]
mod properties;
