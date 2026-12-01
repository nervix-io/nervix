//! Pulsar topic ingestor composition from its typed start plan, and the retirement of its input.
//!
//! Layer: data plane.
//!
//! - **Owns.** Converting the decided Pulsar topic plan to its connector's plan, under the
//!   domain-qualified name its consumers register with, and retiring an input by removing its owned
//!   subscription when the replacement no longer reads it.
//! - **Depends on.** The composition path, the Pulsar connector, the decided start plan and
//!   pre-resolved runtime execution handles.
//! - **Must not know.** The Pulsar driver, consumer lifecycle, Plexus parsing, registry validation,
//!   or placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::ResultExt as _;
use nervix_connector::{IngestorConnector as _, IngestorHost, ResolvedClientConfig};
use nervix_connector_pulsar::{
    PulsarAckReceipts, PulsarTopicIngestor, PulsarTopicIngestorPlan, PulsarTopicIngestorSettings,
};
use nervix_models::{ClientConfigEntry, IngestAcknowledgement};

use super::{
    super::*,
    IngestorConnectorStartError, IngestorStartError,
    composition::{BrokerLoop, ComposedUnit, IngestorComposition},
    connector_host::IngestorEntityServices,
};

const _: () = assert!(matches!(
    PulsarTopicIngestor::KIND,
    nervix_models::IngestorEntityKind::Pulsar(nervix_models::PulsarIngestorEntity::Topic)
));

impl IngestorComposition for PulsarTopicIngestorStartPlan {
    type Connector = PulsarTopicIngestor;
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
    ) -> error_stack::Result<PulsarTopicIngestorPlan, IngestorStartError> {
        PulsarTopicIngestorPlan::connect(self.settings(&client.entries, unit.ingestor), host)
            .await
            .change_context_lazy(|| unit.ingestor.initialize_failure())
    }
}

impl PulsarTopicIngestorStartPlan {
    /// Removes an owned subscription the replacement does not read, after this input's exact
    /// ingestor tasks stop. The caller reports failures best-effort and still starts the replacement.
    pub(super) async fn retire_before(
        &self,
        runtime: &Runtime,
        ingestor: &IngestorSpec,
        _units: &[Unit],
        replacement: Option<&Self>,
    ) -> error_stack::Result<(), RuntimeError> {
        let context = || RuntimeError::RetireIngestorEntity {
            domain: ingestor.domain.clone(),
            ingestor: ingestor.name.clone(),
        };
        // The resolved client keeps the lease of its pinned resource mounts until the removal
        // has finished with them.
        let resolved = runtime
            .resolve_client_config(
                &ingestor.domain,
                self.client.mount.as_ref(),
                &self.client.config,
            )
            .change_context(IngestorConnectorStartError::ClientConfiguration)
            .change_context_lazy(context)?;
        let settings = self.settings(&resolved.entries, ingestor);
        if let Some(replacement) = replacement {
            let replacement_config = runtime
                .resolve_client_config(
                    &ingestor.domain,
                    replacement.client.mount.as_ref(),
                    &replacement.client.config,
                )
                .change_context(IngestorConnectorStartError::ClientConfiguration)
                .change_context_lazy(context)?;
            let replacement_settings = replacement.settings(&replacement_config.entries, ingestor);
            let retained = settings
                .reads_same_subscription(&replacement_settings)
                .change_context_lazy(context)?;
            if retained {
                return Ok(());
            }
        }
        // The removal reaches this node as the retired ingestor's own connector does: through a
        // handle of that ingestor, which ends with the removal.
        let host = runtime.ingestor_connector_host(ingestor, IngestorEntityServices::default());
        PulsarTopicIngestorPlan::remove_subscription(settings, host.handle())
            .await
            .change_context_lazy(context)
    }

    /// What this input's connector subscribes with. Its consumers register under the ingestor's
    /// name qualified by its domain, so ingestors of one name in different domains are told apart
    /// on the broker.
    fn settings<'a>(
        &'a self,
        config: &'a [ClientConfigEntry],
        ingestor: &IngestorSpec,
    ) -> PulsarTopicIngestorSettings<'a> {
        // A mode without an acknowledgement tree reads one message at a time, so only an
        // acknowledged mode waits for the broker to answer what it acknowledges.
        let ack_receipts = match &self.mode {
            nervix_models::PulsarIngestMode::NoAck => PulsarAckReceipts::Unawaited,
            nervix_models::PulsarIngestMode::AckSequential { .. }
            | nervix_models::PulsarIngestMode::AckParallel { .. } => PulsarAckReceipts::Awaited,
        };
        PulsarTopicIngestorSettings {
            config,
            topic: &self.topic,
            subscription: self.subscription.clone(),
            consumer_name: format!("{}~{}", ingestor.domain.as_str(), ingestor.name.as_str()),
            ack_receipts,
            assignment: self.assignment,
        }
    }
}
