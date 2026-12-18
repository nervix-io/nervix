//! Client producer composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Choosing the request loop for the in-server client producer connector.
//! - **Depends on.** The composer and the client producer connector's typed plan.
//! - **Must not know.** Sessions, placement or producer attachment bookkeeping.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::IngestorHost;

use super::{
    IngestorStartError,
    composition::{ComposedUnit, IngestorComposition, NoClient, RequestLoop},
    connector::RuntimeIngestorHostSpec,
};
use crate::runtime::client_ingestor::{ClientProducerConnector, ClientProducerConnectorPlan};

impl IngestorComposition<RuntimeIngestorHostSpec> for ClientProducerConnectorPlan {
    type Connector = ClientProducerConnector;
    type Loop = RequestLoop;
    type Client = NoClient;

    async fn connector_plan(
        self,
        _unit: &ComposedUnit<'_>,
        _client: NoClient,
        _host: &IngestorHost,
    ) -> error_stack::Result<Self, IngestorStartError> {
        Ok(self)
    }
}
