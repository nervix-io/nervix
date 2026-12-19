//! HTTP request ingestor composition from its typed start plan.
//!
//! Layer: data plane.
//!
//! - **Owns.** Converting the decided HTTP request plan to its connector's plan, under the
//!   cluster's HTTP header limits.
//! - **Depends on.** The composition path, the HTTP connector and the decided start plan.
//! - **Must not know.** HTTP request or response details, how the host polls, Plexus parsing,
//!   registry validation, or placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::{IngestorConnector as _, IngestorHost, ResolvedClientConfig};
use nervix_connector_http::{HttpPollResponse, HttpRequestIngestor, HttpRequestIngestorPlan};
use nervix_models::{DomainClockPeriod, HTTP_MAX_BODY_SIZE_CLAUSE, HttpBodyReading};

use super::{
    super::*,
    IngestorStartError,
    composition::{ComposedUnit, IngestorComposition, PacedLoop, PolledIngestor},
};

const _: () = assert!(matches!(
    HttpRequestIngestor::KIND,
    nervix_models::IngestorEntityKind::Http(nervix_models::HttpIngestorEntity::Request)
));

/// How the connector reads a poll's response body that `reading` describes: whole within
/// `MAX BODY SIZE`, or as it arrives, for the host to decode value by value.
fn connector_reading(reading: HttpBodyReading) -> HttpPollResponse {
    match reading {
        HttpBodyReading::Whole { max_body_size } => HttpPollResponse::Whole { max_body_size },
        HttpBodyReading::ValueByValue { max_value_size } => {
            HttpPollResponse::ValueByValue { max_value_size }
        }
    }
}

impl PolledIngestor for HttpRequestIngestorStartPlan {
    fn every(&self) -> DomainClockPeriod {
        self.every
    }
}

impl IngestorComposition for HttpRequestIngestorStartPlan {
    type Connector = HttpRequestIngestor;
    type Loop = PacedLoop;
    type Client = ResolvedClientConfig;

    /// A codec that reads the answer value by value bounds each value by `MAX BODY SIZE`.
    fn value_limit(&self) -> Option<ValueLimit> {
        match self.response {
            HttpBodyReading::Whole { .. } => None,
            HttpBodyReading::ValueByValue { max_value_size } => Some(ValueLimit {
                clause: HTTP_MAX_BODY_SIZE_CLAUSE,
                size: max_value_size,
            }),
        }
    }

    async fn connector_plan(
        self,
        unit: &ComposedUnit<'_>,
        client: ResolvedClientConfig,
        _host: &IngestorHost,
    ) -> error_stack::Result<HttpRequestIngestorPlan, IngestorStartError> {
        Ok(HttpRequestIngestorPlan {
            config: client.entries,
            method: self.method,
            headers: self.headers,
            header_limits: unit.runtime.cluster_parameters().http_header_limits(),
            response: connector_reading(self.response),
            responses: self.responses,
        })
    }
}
