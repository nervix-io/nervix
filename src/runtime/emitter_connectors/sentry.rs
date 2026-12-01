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

use nervix_connector_sentry::{SentryEventEmitter, SentryEventEmitterConfig};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, EncodedRecords},
};

const _: () = assert!(matches!(
    SentryEventEmitter::KIND,
    nervix_models::EmitterEntityKind::Sentry(nervix_models::SentryEmitterEntity::Event)
));

impl EmitterComposition for SentryEventEmitterPlan {
    type Connector = SentryEventEmitter;
    type Input = EncodedRecords;

    fn connector_plan(
        &self,
        _unit: &EmitterUnit<'_>,
        _input: &EncodedRecords,
    ) -> SentryEventEmitterConfig {
        SentryEventEmitterConfig {
            config: self.client.config.entries.clone(),
            platform: self.platform.clone(),
        }
    }
}
