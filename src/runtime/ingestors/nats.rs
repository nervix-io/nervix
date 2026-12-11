//! NATS ingestor composition from its typed start plans.
//!
//! Layer: data plane.
//!
//! - **Owns.** Converting the decided NATS subject and stream plans to their connectors' plans,
//!   with the delivery window a stream plan's acknowledgement mode sets.
//! - **Depends on.** The composition path, the NATS connectors and the decided start plans.
//! - **Must not know.** The NATS driver, subscription lifecycle, how the host takes in what a
//!   subscription keeps receiving, Plexus parsing, registry validation, or placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::{
    IngestorAckPolicy, IngestorConnector as _, IngestorHost, ResolvedClientConfig,
};
use nervix_connector_nats::{
    NatsStreamIngestor, NatsStreamIngestorPlan, NatsSubjectIngestor, NatsSubjectIngestorPlan,
};

use super::{
    super::*,
    IngestorStartError,
    composition::{BrokerLoop, ComposedUnit, IngestorComposition},
};

const _: () = assert!(matches!(
    NatsSubjectIngestor::KIND,
    nervix_models::IngestorEntityKind::Nats(nervix_models::NatsIngestorEntity::Subject)
));

const _: () = assert!(matches!(
    NatsStreamIngestor::KIND,
    nervix_models::IngestorEntityKind::Nats(nervix_models::NatsIngestorEntity::Stream)
));

impl IngestorComposition for NatsSubjectIngestorStartPlan {
    type Connector = NatsSubjectIngestor;
    type Loop = BrokerLoop;
    type Client = ResolvedClientConfig;

    fn instances(&self) -> NonZeroU64 {
        self.instances
    }

    async fn connector_plan(
        self,
        _unit: &ComposedUnit<'_>,
        client: ResolvedClientConfig,
        _host: &IngestorHost,
    ) -> error_stack::Result<NatsSubjectIngestorPlan, IngestorStartError> {
        Ok(NatsSubjectIngestorPlan::new(
            client.entries,
            self.subject,
            self.queue_group,
        ))
    }
}

impl IngestorComposition for NatsStreamIngestorStartPlan {
    type Connector = NatsStreamIngestor;
    type Loop = BrokerLoop;
    type Client = ResolvedClientConfig;

    fn acknowledgement(&self) -> IngestorAckPolicy {
        self.acknowledgement.host_policy()
    }

    async fn connector_plan(
        self,
        _unit: &ComposedUnit<'_>,
        client: ResolvedClientConfig,
        _host: &IngestorHost,
    ) -> error_stack::Result<NatsStreamIngestorPlan, IngestorStartError> {
        // The connector sizes the inbox its pull requests deliver to for the most one read takes.
        let window = self.acknowledgement.window();
        Ok(NatsStreamIngestorPlan::new(
            client.entries,
            self.stream,
            self.consumer,
            window,
        ))
    }
}
