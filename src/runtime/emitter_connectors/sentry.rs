//! Sentry event emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided Sentry event plan to its connector's plan.
//! - **Depends on.** The composition path, the connector and the decided start plan.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::EmitterStartResult;
use nervix_connector_sentry::{SentryEventEmitter, SentryEventEmitterConfig};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, EncodedRecords},
};

const _: () = assert!(matches!(
    SentryEventEmitter::KIND,
    nervix_models::EmitterEntityKind::Sentry(nervix_models::SentryEmitterEntity::Event)
));

impl SentryEventEmitterPlan {
    /// The plan its connector opens with: the project the rendered client's `dsn` names, the
    /// platform its events take, and the client's other settings.
    fn connector_config(&self) -> EmitterStartResult<SentryEventEmitterConfig> {
        SentryEventEmitterConfig::from_rendered_config(
            self.client.config.entries.clone(),
            self.platform.clone(),
        )
    }
}

impl EmitterComposition for SentryEventEmitterPlan {
    type Connector = SentryEventEmitter;
    type Input = EncodedRecords;

    fn connector_plan(
        &self,
        _unit: &EmitterUnit<'_>,
        _input: &EncodedRecords,
    ) -> EmitterStartResult<SentryEventEmitterConfig> {
        self.connector_config()
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "sentry_properties.rs"]
mod properties;
