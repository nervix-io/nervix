//! The OpenTelemetry LOGS emitter entity.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The entity's typed configuration and connector declaration.
//! - **Depends on.** The connector contract and private OTLP encoder.
//! - **Must not know.** Graphs, Models, branches or host scheduling.

#![cfg_attr(nervix_lint, nervix::layer(engine, reason = "owns one OTLP entity"))]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "receives a typed entity configuration")
)]

use async_trait::async_trait;
use nervix_connector::{
    EmitterFinishResult, EmitterHost, EmitterLifecycle, EmitterRowRequest, EmitterStartResult,
    EmitterWriteResult, MappedEmitterRows, RowRequestEmitter, RowRequestOutcome,
    RowRequestPreparation,
};
use nervix_primitives::time::Instant;

use super::{
    OtelExportConfig,
    otlp::{OtlpEncoder, OtlpSignal},
};

/// The resolved parameters of one logs emitter.
pub struct OtelLogsEmitterConfig {
    pub export: OtelExportConfig,
}

/// Exports mapped rows as OTLP logs.
pub struct OtelLogsEmitter(OtlpEncoder);

impl OtelLogsEmitter {
    pub const KIND: nervix_models::EmitterEntityKind =
        nervix_models::EmitterEntityKind::Otel(nervix_models::OtelEmitterEntity::Logs);

    fn prepare(config: OtelLogsEmitterConfig, _host: EmitterHost) -> EmitterStartResult<Self> {
        OtlpEncoder::new(config.export.into_encoder(OtlpSignal::Logs), _host).map(Self)
    }
}

#[async_trait]
impl EmitterLifecycle for OtelLogsEmitter {
    fn kind(&self) -> nervix_models::EmitterEntityKind {
        Self::KIND
    }
    async fn finish(&mut self, deadline: Instant) -> EmitterFinishResult {
        self.0.finish(deadline).await
    }
}

#[async_trait]
impl RowRequestEmitter for OtelLogsEmitter {
    async fn prepare(
        &mut self,
        rows: MappedEmitterRows<'_>,
    ) -> EmitterWriteResult<RowRequestPreparation> {
        self.0.prepare(rows).await
    }
    async fn publish(&mut self, requests: Vec<EmitterRowRequest>) -> RowRequestOutcome {
        self.0.publish(requests).await
    }
}

impl nervix_connector::ConnectorDeclarations for OtelLogsEmitter {
    const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames =
        nervix_connector_otel_declarations::OtelDeclarations::DEFINED_NAMES;
}

impl nervix_connector::EmitterConnector for OtelLogsEmitter {
    const KIND: nervix_models::EmitterEntityKind = Self::KIND;
    type Plan = OtelLogsEmitterConfig;
    async fn open(plan: Self::Plan, host: EmitterHost) -> EmitterStartResult<Self> {
        Self::prepare(plan, host)
    }
}
