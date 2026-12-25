//! NATS subject and stream emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided NATS subject and stream plans to their connectors' plans,
//!   under the emitter's retry policy.
//! - **Depends on.** The composition path, the connector and the decided start plan.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::{EmitterStartResult, ParsedRetryPolicy};
use nervix_connector_nats::{
    NatsStreamEmitter, NatsStreamEmitterConfig, NatsSubjectEmitter, NatsSubjectEmitterConfig,
};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, EncodedRecords},
};

const _: () = assert!(matches!(
    NatsSubjectEmitter::KIND,
    nervix_models::EmitterEntityKind::Nats(nervix_models::NatsEmitterEntity::Subject)
));

const _: () = assert!(matches!(
    NatsStreamEmitter::KIND,
    nervix_models::EmitterEntityKind::Nats(nervix_models::NatsEmitterEntity::Stream)
));

impl EmitterComposition for NatsSubjectEmitterPlan {
    type Connector = NatsSubjectEmitter;
    type Input = EncodedRecords;

    fn connector_plan(
        &self,
        unit: &EmitterUnit<'_>,
        _input: &EncodedRecords,
    ) -> EmitterStartResult<NatsSubjectEmitterConfig> {
        Ok(NatsSubjectEmitterConfig {
            config: self.client.config.entries.clone(),
            subject: self.subject.clone(),
            retry_policy: unit
                .plan
                .reopen_policy
                .retry_policy()
                .assured("NATS SUBJECT emitters declare a MODE retry policy"),
        })
    }
}

impl EmitterComposition for NatsStreamEmitterPlan {
    type Connector = NatsStreamEmitter;
    type Input = EncodedRecords;

    fn connector_plan(
        &self,
        unit: &EmitterUnit<'_>,
        _input: &EncodedRecords,
    ) -> EmitterStartResult<NatsStreamEmitterConfig> {
        Ok(self.connector_config(
            unit.plan
                .reopen_policy
                .retry_policy()
                .assured("NATS STREAM emitters declare a MODE retry policy"),
        ))
    }
}

impl NatsStreamEmitterPlan {
    pub(super) fn connector_config(
        &self,
        retry_policy: ParsedRetryPolicy,
    ) -> NatsStreamEmitterConfig {
        NatsStreamEmitterConfig {
            config: self.client.config.entries.clone(),
            stream: self.stream.clone(),
            subject: self.subject.clone(),
            confirmation: self.confirmation.connector_confirmation(),
            retry_policy,
        }
    }
}
