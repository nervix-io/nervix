//! Syslog listener ingestor composition from its typed start plan.
//!
//! Layer: data plane.
//!
//! - **Owns.** Converting the decided Syslog listener plan to its connector's plan, bound to this
//!   node's listener address.
//! - **Depends on.** The composition path, the Syslog connector, the decided start plan, and a
//!   test-only listener fault channel supplied by the harness.
//! - **Must not know.** Syslog socket drivers, framing, TLS configuration, how the host takes in
//!   what the listener receives, Plexus parsing, registry validation, or placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::ResultExt as _;
use nervix_connector::{IngestorConnector as _, IngestorHost, ResolvedClientConfig};
use nervix_connector_syslog::{SyslogListenerIngestor, SyslogListenerIngestorPlan};

use super::{
    super::*,
    IngestorStartError,
    composition::{BrokerLoop, ComposedUnit, IngestorComposition},
};

const _: () = assert!(matches!(
    SyslogListenerIngestor::KIND,
    nervix_models::IngestorEntityKind::Syslog(nervix_models::SyslogIngestorEntity::Listener)
));

impl IngestorComposition for SyslogListenerIngestorStartPlan {
    type Connector = SyslogListenerIngestor;
    type Loop = BrokerLoop;
    type Client = ResolvedClientConfig;

    async fn connector_plan(
        self,
        unit: &ComposedUnit<'_>,
        client: ResolvedClientConfig,
        _host: &IngestorHost,
    ) -> error_stack::Result<SyslogListenerIngestorPlan, IngestorStartError> {
        let runtime = unit.runtime;
        let connector = SyslogListenerIngestorPlan::new(
            client.entries,
            |configured| runtime.syslog_ingestor_bind_addr(configured),
            runtime.inner.connector_host.syslog,
        )
        .change_context_lazy(|| unit.ingestor.initialize_failure())?;
        #[cfg(feature = "testing")]
        let connector =
            connector.with_listener_faults(runtime.inner.fault_injection.syslog_listener_faults());
        Ok(connector)
    }
}
