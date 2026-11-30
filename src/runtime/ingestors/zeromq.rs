//! ZeroMQ pull ingestor composition from its typed start plan.
//!
//! Layer: data plane.
//!
//! - **Owns.** Converting the decided ZeroMQ pull plan to its connector's plan.
//! - **Depends on.** The composition path, the ZeroMQ connector and the decided start plan.
//! - **Must not know.** The ZeroMQ driver, socket lifecycle, how the host takes in what the socket
//!   keeps reading, Plexus parsing, registry validation, or placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::{IngestorConnector as _, IngestorHost, ResolvedClientConfig};
use nervix_connector_zeromq::{ZeroMqPullIngestor, ZeroMqPullIngestorPlan};
use nervix_models::IngestAcknowledgement;

use super::{
    super::*,
    IngestorStartError,
    composition::{BrokerLoop, ComposedUnit, IngestorComposition},
};

const _: () = assert!(matches!(
    ZeroMqPullIngestor::KIND,
    nervix_models::IngestorEntityKind::ZeroMq(nervix_models::ZeroMqIngestorEntity::Pull)
));

impl IngestorComposition for ZeroMqPullIngestorStartPlan {
    type Connector = ZeroMqPullIngestor;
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
    ) -> error_stack::Result<ZeroMqPullIngestorPlan, IngestorStartError> {
        Ok(ZeroMqPullIngestorPlan::new(client.entries))
    }
}
