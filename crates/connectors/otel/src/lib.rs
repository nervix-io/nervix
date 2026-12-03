//! OpenTelemetry LOGS, TRACES and METRICS emitter entities.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** One typed plan and emitter per signal. A private engine shared by the three
//!   emitters encodes OpenTelemetry Protocol (OTLP) requests, manages the HTTP and gRPC clients,
//!   and interprets collector responses.
//! - **Depends on.** The connector contract (`nervix-connector`), vocabulary values
//!   (`nervix-models`), the node resolver (`nervix-dns`) and `nervix-primitives`. It uses
//!   `ahash`, `arrow-array`, `arrow-schema`, `async-trait`, `error-stack`, `faster-hex`,
//!   `flate2`, `meticulous`, `nervix-approx-into`, `thiserror`, `tokio` and `tracing`.
//!   The protocol and transport stack is `opentelemetry-proto`, `otel-prost`, `otel-tonic`,
//!   `otel-tonic-types`, `hyper-util`, `reqwest` and `url`.
//! - **Must not know.** Models or Plexus, graph routing, registry state, placement, host buffering,
//!   flush or retry cadence, or another connector implementation.
//!
//! Current boundary violation: opening either transport can read configured TLS files on the
//! host's asynchronous task. HTTP setup also reads the host trust store there. The connector
//! contract assigns these reads to the node's executor.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns typed OTLP entities")
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "the host supplies typed entity plans")
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(implementation, reason = "owns a concrete connector and its driver")
)]

pub mod logs;
pub mod metrics;
mod otlp;
pub mod traces;

pub use logs::{OtelLogsEmitter, OtelLogsEmitterConfig};
pub use metrics::{OtelMetricsEmitter, OtelMetricsEmitterConfig};
pub use otlp::{
    OtelAggregationTemporality, OtelLiteral, OtelMetric, OtelMetricKind, OtelResourceAttribute,
    OtelScope,
};
pub use traces::{OtelTracesEmitter, OtelTracesEmitterConfig};

/// Parameters common to every OTLP export, without an entity selector.
///
/// The node resolver an export's client dials through and the outward TLS policy the handshakes
/// of its HTTP transport take reach each emitter through its host handle.
pub struct OtelExportConfig {
    pub config: Vec<nervix_models::ClientConfigEntry>,
    pub batch: Option<nervix_models::EmitterBatchPolicy>,
    pub values: Vec<String>,
    pub attributes: Vec<String>,
    pub resource: Vec<OtelResourceAttribute>,
    pub scope: Option<OtelScope>,
    pub mapped_schema: nervix_primitives::sync::StdArc<arrow_schema::Schema>,
}

impl OtelExportConfig {
    fn into_encoder(self, signal: otlp::OtlpSignal) -> otlp::OtlpEncoderConfig {
        let Self {
            config,
            batch,
            values,
            attributes,
            resource,
            scope,
            mapped_schema,
        } = self;
        otlp::OtlpEncoderConfig {
            config,
            signal,
            batch,
            values,
            attributes,
            resource,
            scope,
            mapped_schema,
        }
    }
}
