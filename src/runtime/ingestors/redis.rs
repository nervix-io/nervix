//! Redis Pub/Sub ingestor composition from its typed start plan.
//!
//! Layer: data plane.
//!
//! - **Owns.** Converting the decided Redis Pub/Sub plan to its connector's plan.
//! - **Depends on.** The composition path, the Redis connector and the decided start plan.
//! - **Must not know.** The Redis driver, subscription lifecycle, how the host takes in what the
//!   subscription keeps receiving, Plexus parsing, registry validation, or placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::{IngestorConnector as _, IngestorHost, ResolvedClientConfig};
use nervix_connector_redis::{RedisPubSubIngestor, RedisPubSubIngestorPlan};
use nervix_models::IngestAcknowledgement;

use super::{
    super::*,
    IngestorStartError,
    composition::{BrokerLoop, ComposedUnit, IngestorComposition},
};

const _: () = assert!(matches!(
    RedisPubSubIngestor::KIND,
    nervix_models::IngestorEntityKind::Redis(nervix_models::RedisIngestorEntity::PubSub)
));

impl IngestorComposition for RedisPubSubIngestorStartPlan {
    type Connector = RedisPubSubIngestor;
    type Loop = BrokerLoop;
    type Client = ResolvedClientConfig;

    fn acknowledgement(&self) -> IngestAcknowledgement<'_> {
        self.mode.acknowledgement()
    }

    async fn connector_plan(
        self,
        _unit: &ComposedUnit<'_>,
        client: ResolvedClientConfig,
        _host: &IngestorHost,
    ) -> error_stack::Result<RedisPubSubIngestorPlan, IngestorStartError> {
        Ok(RedisPubSubIngestorPlan::new(
            client.entries,
            self.subscription,
        ))
    }
}
