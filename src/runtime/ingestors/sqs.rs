//! SQS queue ingestor composition from its typed start plan.
//!
//! Layer: data plane.
//!
//! - **Owns.** Converting the decided SQS queue plan to its connector's plan, whose client is built
//!   without a request.
//! - **Depends on.** The composition path, the SQS connector and the decided start plan.
//! - **Must not know.** The SQS SDK, queue polling, Plexus parsing, registry validation, or
//!   placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::ResultExt as _;
use nervix_connector::{IngestorConnector as _, IngestorHost, ResolvedClientConfig};
use nervix_connector_sqs::{SqsQueueIngestor, SqsQueueIngestorPlan};
use nervix_models::IngestAcknowledgement;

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

    fn acknowledgement(&self) -> IngestAcknowledgement<'_> {
        self.mode.acknowledgement()
    }

    async fn connector_plan(
        self,
        unit: &ComposedUnit<'_>,
        client: ResolvedClientConfig,
        host: &IngestorHost,
    ) -> error_stack::Result<SqsQueueIngestorPlan, IngestorStartError> {
        // The plan builds its client without a request; each instance looks the queue up when it
        // resumes, so an unreachable service is a transient ingestor failure, not a failed start.
        SqsQueueIngestorPlan::new(&client.entries, self.queue, host)
            .await
            .change_context_lazy(|| unit.ingestor.initialize_failure())
    }
}
