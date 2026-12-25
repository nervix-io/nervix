//! Client consumer emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Opening the server-owned client consumer, which application sessions read.
//! - **Depends on.** The composition path, the host's client emitter endpoint and the decided start
//!   plan.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use async_trait::async_trait;

use super::{
    super::*,
    composition::{ComposedEmitter, EmitterUnit},
};

const _: () = assert!(
    <ClientConsumerConnector as nervix_connector::ConnectorDeclarations>::DEFINED_NAMES.const_eq(
        &nervix_models::defined_names(nervix_models::ConnectorKind::Client)
    ),
    "client consumer declarations must match the vocabulary declaration for CLIENT"
);

#[async_trait]
impl ComposedEmitter for ClientConsumerEmitterPlan {
    async fn open(
        &self,
        unit: &EmitterUnit<'_>,
    ) -> EmitterRuntimeResult<Box<dyn EmitterConnector>> {
        Ok(Box::new(ClientConsumerConnector::new(
            unit.context,
            self,
            unit.output_schema.clone(),
            unit.plan
                .reopen_policy
                .retry_policy()
                .assured("CLIENT CONSUMER emitters declare a MODE retry policy"),
            unit.plan.give_up_after,
        )))
    }
}
