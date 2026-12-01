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
    PulsarAckReceipts, PulsarSubscriptionRemoval, PulsarTopicIngestor, PulsarTopicIngestorPlan,
    PulsarTopicIngestorSettings,
};
use nervix_models::{ClientConfigEntry, IngestAcknowledgement};

use super::{
    super::*,
    IngestorConnectorStartError, IngestorStartError, RetiringIngestorInput,
    composition::{BrokerLoop, ComposedUnit, IngestorComposition},
    connector_host::{IngestorConnectorHost, IngestorEntityServices},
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

/// One retiring Pulsar input's owned subscription, with the client that removes it resolved.
struct RetiringPulsarSubscription<'a> {
    source: &'a PulsarTopicIngestorStartPlan,
    ingestor: &'a IngestorSpec,
    /// The resolved client keeps the lease of its pinned resource mounts until the removal has
    /// finished with them.
    client: ResolvedClientConfig,
    /// The removal reaches this node as the retired ingestor's own connector does: through a handle
    /// of that ingestor, which ends with the removal.
    host: IngestorConnectorHost,
}

impl RetiringPulsarSubscription<'_> {
    fn settings(&self) -> PulsarTopicIngestorSettings<'_> {
        self.source.settings(&self.client.entries, self.ingestor)
    }

    /// The failure of this ingestor's retirement.
    fn retirement_failure(&self) -> RuntimeError {
        RuntimeError::RetireIngestorEntity {
            domain: self.ingestor.domain.clone(),
            ingestor: self.ingestor.name.clone(),
        }
    }
}

impl Runtime {
    /// Removes, best-effort, the owned subscription of every Pulsar input in `retiring` that its
    /// replacement does not read, once each ingestor's exact tasks stopped, and reports every
    /// failure. A broker that does not answer never fails the change.
    ///
    /// The removals run at once, so brokers that do not answer delay a change no longer than one
    /// removal's budget, however many subscriptions it removes, and one that does not answer holds
    /// up no other ingestor's removal. Several ingestors may own one subscription, whose removals the
    /// broker refuses while another of them is connected; a removal it refuses tries again when the
    /// others have ended. Each removal opens one connection.
    pub(super) async fn retire_pulsar_inputs(&self, retiring: &[&RetiringIngestorInput]) {
        let mut subscriptions = Vec::new();
        for retirement in retiring {
            nervix_primitives::task::consume_budget().await;
            match self.retiring_pulsar_subscription(retirement) {
                Ok(Some(subscription)) => subscriptions.push(subscription),
                // The replacement reads the same subscription, which stays with its backlog.
                Ok(None) => {}
                Err(error) => self.events().report_error(format!("{error:#}")),
            }
        }
        let mut owners = BTreeMap::new();
        for subscription in &subscriptions {
            owners
                .entry(subscription.settings().owned_subscription())
                .or_insert_with(Vec::new)
                .push(subscription);
        }
        let mut removals = owners
            .into_values()
            .map(|owners| Box::pin(self.remove_pulsar_subscription(owners)))
            .collect::<FuturesUnordered<_>>();
        while removals.next().await.is_some() {
            nervix_primitives::task::consume_budget().await;
        }
    }

    /// Removes one subscription for each of the ingestors `owners` that owned it, and reports every
    /// failure.
    async fn remove_pulsar_subscription(&self, owners: Vec<&RetiringPulsarSubscription<'_>>) {
        let connecting = owners
            .iter()
            .map(|owner| {
                PulsarTopicIngestorPlan::connect_removal(owner.settings(), owner.host.handle())
            })
            .collect();
        let removed = PulsarSubscriptionRemoval::remove_each(connecting).await;
        for (owner, removed) in owners.iter().zip(removed) {
            if let Err(error) = removed {
                let report = error.change_context(owner.retirement_failure());
                self.events().report_error(format!("{report:#}"));
            }
        }
    }

    /// The owned subscription that retiring `retirement` removes, with its client resolved. It is
    /// absent when the input reads none or its replacement reads the same one, which stays with
    /// its backlog. A failure to resolve or to compare leaves the subscription as it is.
    fn retiring_pulsar_subscription<'a>(
        &self,
        retirement: &'a RetiringIngestorInput,
    ) -> error_stack::Result<Option<RetiringPulsarSubscription<'a>>, RuntimeError> {
        let Some(source) = retirement.pulsar_previous() else {
            return Ok(None);
        };
        let ingestor = &retirement.previous.ingestor;
        let context = || RuntimeError::RetireIngestorEntity {
            domain: ingestor.domain.clone(),
            ingestor: ingestor.name.clone(),
        };
        let client = self
            .resolve_client_config(
                &ingestor.domain,
                source.client.mount.as_ref(),
                &source.client.config,
            )
            .change_context(IngestorConnectorStartError::ClientConfiguration)
            .change_context_lazy(context)?;
        if let Some(replacement) = retirement.pulsar_replacement() {
            let replacement_client = self
                .resolve_client_config(
                    &ingestor.domain,
                    replacement.client.mount.as_ref(),
                    &replacement.client.config,
                )
                .change_context(IngestorConnectorStartError::ClientConfiguration)
                .change_context_lazy(context)?;
            let retained = source
                .settings(&client.entries, ingestor)
                .reads_same_subscription(
                    &replacement.settings(&replacement_client.entries, ingestor),
                )
                .change_context_lazy(context)?;
            if retained {
                return Ok(None);
            }
        }
        let host = self.ingestor_connector_host(ingestor, IngestorEntityServices::default());
        Ok(Some(RetiringPulsarSubscription {
            source,
            ingestor,
            client,
            host,
        }))
    }
}

impl PulsarTopicIngestorStartPlan {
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
