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

use nervix_connector::{IngestorConnector as _, IngestorHost, ResolvedClientConfig};
use nervix_connector_rabbitmq::{
    RabbitMqConsumerMode, RabbitMqQueueIngestor, RabbitMqQueueIngestorPlan,
};
use nervix_models::{IngestAcknowledgement, RabbitMqIngestMode};

use super::{
    super::*,
    IngestorStartError,
    composition::{BrokerLoop, ComposedUnit, IngestorComposition},
};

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

    fn acknowledgement(&self) -> IngestAcknowledgement<'_> {
        self.mode.acknowledgement()
    }

    async fn connector_plan(
        self,
        unit: &ComposedUnit<'_>,
        client: ResolvedClientConfig,
        _host: &IngestorHost,
    ) -> error_stack::Result<RabbitMqQueueIngestorPlan, IngestorStartError> {
        let consumer_mode = match &self.mode {
            RabbitMqIngestMode::NoAck => RabbitMqConsumerMode::NoAck,
            RabbitMqIngestMode::AckSequential { .. } => RabbitMqConsumerMode::Ack {
                prefetch: std::num::NonZeroU16::MIN,
            },
            RabbitMqIngestMode::AckParallel { max, .. } => {
                RabbitMqConsumerMode::Ack { prefetch: *max }
            }
        };
        Ok(RabbitMqQueueIngestorPlan::new(
            client.entries,
            self.queue,
            unit.ingestor.name.as_str().to_string(),
            consumer_mode,
        ))
    }
}
