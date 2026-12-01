//! WebSocket client ingestor composition from its typed start plan.
//!
//! Layer: data plane.
//!
//! - **Owns.** Converting the decided WebSocket connection plan to its connector's plan, and
//!   handing its connector the signaling protocol the domain compiled for it.
//! - **Depends on.** The composition path, the WebSocket connector, the domain's compiled signaling
//!   protocols and the decided start plan.
//! - **Must not know.** WebSocket transport internals, how the host takes in what the connection
//!   receives, Plexus parsing, registry validation, or placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::ResultExt as _;
use nervix_connector::{IngestorConnector as _, IngestorHost, ResolvedClientConfig};
use nervix_connector_websockets::{
    WebsocketsConnectionIngestor, WebsocketsConnectionIngestorPlan, WebsocketsSignalingProtocol,
};
use nervix_models::IngestAcknowledgement;

use super::{
    super::*,
    IngestorConnectorStartError, IngestorStartError,
    composition::{BrokerLoop, ComposedUnit, IngestorComposition, UnitServices},
};

const _: () = assert!(matches!(
    WebsocketsConnectionIngestor::KIND,
    nervix_models::IngestorEntityKind::Websockets(
        nervix_models::WebsocketsIngestorEntity::Connection
    )
));

impl IngestorComposition for WebsocketsConnectionIngestorStartPlan {
    type Connector = WebsocketsConnectionIngestor;
    type Loop = BrokerLoop;
    type Client = ResolvedClientConfig;

    fn acknowledgement(&self) -> IngestAcknowledgement<'_> {
        self.mode.acknowledgement()
    }

    /// The protocol an ingestor names reaches its connector through its host handle, as the shared
    /// value the domain compiled; the connector's plan says nothing of it.
    async fn services(
        &self,
        unit: &ComposedUnit<'_>,
    ) -> error_stack::Result<UnitServices, IngestorStartError> {
        let mut services = UnitServices::default();
        let Some(name) = &self.signaling_protocol else {
            return Ok(services);
        };
        let protocol = unit
            .runtime
            .signaling_protocol(&unit.ingestor.domain, name)
            .await;
        let Some(protocol) = protocol else {
            return Err(unit.ingestor.connector_start_failure(
                IngestorConnectorStartError::SignalingProtocolMissing {
                    protocol: name.clone(),
                },
            ));
        };
        // Typed as the connector asks for it: its handle answers by exactly this type.
        let shared: WebsocketsSignalingProtocol = protocol;
        services.entity.signaling_protocol = Some(Box::new(shared));
        Ok(services)
    }

    async fn connector_plan(
        self,
        unit: &ComposedUnit<'_>,
        client: ResolvedClientConfig,
        _host: &IngestorHost,
    ) -> error_stack::Result<WebsocketsConnectionIngestorPlan, IngestorStartError> {
        WebsocketsConnectionIngestorPlan::new(client.entries, self.headers)
            .change_context_lazy(|| unit.ingestor.initialize_failure())
    }
}
