//! SQS queue ingestor composition from its typed start plan.
//!
//! Layer: data plane.
//!
//! - **Owns.** Converting the decided SQS queue plan to the configuration its connector opens.
//! - **Depends on.** The composition path, the SQS connector and the decided start plan.
//! - **Must not know.** The SQS SDK, queue polling, Plexus parsing, registry validation, or
//!   placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::{
    IngestorAckPolicy, IngestorConnector as _, IngestorHost, ResolvedClientConfig,
};
use nervix_connector_sqs::{SqsQueueIngestor, SqsQueueIngestorPlan};
use nervix_models::SqsQueueName;

use super::{
    super::*,
    IngestorStartError,
    composition::{BrokerLoop, ComposedUnit, IngestorComposition},
};

const _: () = assert!(matches!(
    SqsQueueIngestor::KIND,
    nervix_models::IngestorEntityKind::Sqs(nervix_models::SqsIngestorEntity::Queue)
));

impl IngestorComposition for SqsQueueIngestorStartPlan {
    type Connector = SqsQueueIngestor;
    type Loop = BrokerLoop;
    type Client = ResolvedClientConfig;

    fn instances(&self) -> NonZeroU64 {
        self.instances
    }

    fn acknowledgement(&self) -> IngestorAckPolicy {
        self.acknowledgement.host_policy()
    }

    async fn connector_plan(
        self,
        _unit: &ComposedUnit<'_>,
        client: ResolvedClientConfig,
        _host: &IngestorHost,
    ) -> error_stack::Result<SqsQueueIngestorPlan, IngestorStartError> {
        Ok(Self::connector_config(self.queue, client))
    }
}

impl SqsQueueIngestorStartPlan {
    pub(in crate::runtime) fn connector_config(
        queue: SqsQueueName,
        client: ResolvedClientConfig,
    ) -> SqsQueueIngestorPlan {
        SqsQueueIngestorPlan {
            config: client.entries,
            queue,
        }
    }
}
