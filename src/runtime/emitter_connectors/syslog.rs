//! Syslog collector emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided Syslog collector plan to its connector's plan, and refusing a
//!   client that could never open while the emitter is built.
//! - **Depends on.** The composition path, the connector and the decided start plan.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::ResultExt as _;
use nervix_connector::EmitterStartResult;
use nervix_connector_syslog::{SyslogCollectorEmitter, SyslogCollectorEmitterConfig};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, EncodedRecords},
};

const _: () = assert!(matches!(
    SyslogCollectorEmitter::KIND,
    nervix_models::EmitterEntityKind::Syslog(nervix_models::SyslogEmitterEntity::Collector)
));

impl EmitterComposition for SyslogCollectorEmitterPlan {
    type Connector = SyslogCollectorEmitter;
    type Input = EncodedRecords;

    /// The connector reads everything it needs from its configuration alone, so it can tell before
    /// the emitter starts that it will never open.
    fn check(&self) -> EmitterRuntimeResult<()> {
        SyslogCollectorEmitter::check_client_config(&self.client.config.entries)
            .change_context(EmitterRuntimeError::InvalidConnectorConfig)
    }

    fn connector_plan(
        &self,
        _unit: &EmitterUnit<'_>,
        _input: &EncodedRecords,
    ) -> EmitterStartResult<SyslogCollectorEmitterConfig> {
        Ok(SyslogCollectorEmitterConfig {
            config: self.client.config.entries.clone(),
        })
    }
}
