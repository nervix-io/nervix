//! WebSocket client ingestor composition from its typed start plan.
//!
//! Layer: data plane.
//!
//! - **Owns.** Converting the decided WebSocket connection plan to its connector's plan, and
//!   handing its connector the compiled form of the signaling protocol that plan carries.
//! - **Depends on.** The composition path, the WebSocket connector, the domain's signaling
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
    IngestorStartError,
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

    /// The protocol the plan carries reaches its connector through its host handle, as the shared
    /// value it compiled to; the connector's plan says nothing of it.
    async fn services(
        &self,
        unit: &ComposedUnit<'_>,
    ) -> error_stack::Result<UnitServices, IngestorStartError> {
        let mut services = UnitServices::default();
        let Some(planned) = &self.signaling_protocol else {
            return Ok(services);
        };
        let domain = &unit.ingestor.domain;
        let installed = unit.runtime.installed_signaling_protocol(domain, planned);
        // Typed as the connector asks for it: its handle answers by exactly this type.
        let protocol: WebsocketsSignalingProtocol = match installed {
            Some(installed) => installed,
            // Declared since the domain's execution was built, which compiled another plan of this
            // name or none.
            None => {
                let wire = Box::pin(unit.runtime.bind_signaling_wire(domain, planned))
                    .await
                    .change_context_lazy(|| unit.ingestor.initialize_failure())?;
                planned
                    .compile(wire)
                    .change_context_lazy(|| unit.ingestor.initialize_failure())?
            }
        };
        services.entity.signaling_protocol = Some(Box::new(protocol));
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

#[cfg(test)]
#[path = "websockets_tests.rs"]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
