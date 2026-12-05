//! Prometheus query ingestor composition from its typed start plan.
//!
//! Layer: data plane.
//!
//! - **Owns.** Converting the decided Prometheus query plan to its connector's plan.
//! - **Depends on.** The composition path, the Prometheus connector and the decided start plan.
//! - **Must not know.** Prometheus query or sample details, how the host polls or takes a poll's
//!   samples in, Plexus parsing, registry validation, or placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::ResultExt as _;
use nervix_connector::{IngestorConnector as _, IngestorHost, ResolvedClientConfig};
use nervix_connector_prometheus::{PrometheusQueryIngestor, PrometheusQueryIngestorPlan};
use nervix_models::DomainClockPeriod;

use super::{
    super::*,
    IngestorStartError,
    composition::{ComposedUnit, IngestorComposition, PacedLoop, PolledIngestor},
};

const _: () = assert!(matches!(
    PrometheusQueryIngestor::KIND,
    nervix_models::IngestorEntityKind::Prometheus(nervix_models::PrometheusIngestorEntity::Query)
));

impl PolledIngestor for PrometheusQueryIngestorStartPlan {
    fn every(&self) -> DomainClockPeriod {
        self.every
    }
}

impl IngestorComposition for PrometheusQueryIngestorStartPlan {
    type Connector = PrometheusQueryIngestor;
    type Loop = PacedLoop;
    type Client = ResolvedClientConfig;

    async fn connector_plan(
        self,
        unit: &ComposedUnit<'_>,
        client: ResolvedClientConfig,
        _host: &IngestorHost,
    ) -> error_stack::Result<PrometheusQueryIngestorPlan, IngestorStartError> {
        PrometheusQueryIngestorPlan::from_rendered_config(
            client.entries,
            self.query,
            self.max_body_size,
        )
        .change_context_lazy(|| unit.ingestor.initialize_failure())
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_models::{DeclaredPolls, IngestorDeclaration as _, IngestorDrive};

    /// The samples a poll's intake batch holds are the rows of the ingest group a node takes each
    /// batch in with, unless the operator lowered the group.
    #[test]
    fn the_declared_intake_batch_is_the_default_ingest_group() {
        let declared = nervix_models::PrometheusQueryIngestor::CAPABILITIES;
        let IngestorDrive::Polls(DeclaredPolls { batch, .. }) = declared.host.drive else {
            panic!("a query ingestor is polled");
        };
        let group = nervix_models::DataPlaneSettings::default().ingest_group_max_rows();
        assert_eq!(batch.most_messages(group), group);
        assert_eq!(batch.most_messages(group * 2), group);
        assert_eq!(batch.most_messages(3), 3);
    }
}
