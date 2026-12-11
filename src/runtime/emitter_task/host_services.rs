//! The services an emitter task's host handle gives the connector it drives.
//!
//! Layer: data plane.
//! - **Owns.** The emitter host's side of each host-handle service: record acknowledgement, the
//!   transient-error and misconfiguration status, readiness, error events, the staging directory,
//!   connector event counters, payload observation, the bounded executor, the node resolver, the
//!   outward TLS policy, the task's end and the general error policy.
//! - **Depends on.** The emitter task's connector context, the connector contract's host-handle
//!   traits, the node's runtime services, events and metrics, and acknowledgement sets.
//! - **Must not know.** Which emitter crate the connector is, how its records are encoded, or the
//!   task loop that decides when it publishes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "emitter task installation binds retained handles before executing its recurring \
                  body"
    )
)]

use std::{path::PathBuf, time::Duration};

use nervix_connector::{
    EmitterBoundedExecution, EmitterEventReporter, EmitterGeneralErrorHandler,
    EmitterNameResolution, EmitterOutwardTls, EmitterRecordAcknowledgementServices,
    EmitterRecordAcknowledgements, EmitterStagingDirectory, EmitterTaskEnd,
    EmitterTransientErrorStatus, HostServiceError, OutwardTlsPolicy,
};
use nervix_dns::DnsResolver;
use nervix_execution::{Executor, HeldLine};
use nervix_models::{
    GeneralErrorPolicy, HeldMemoryHolder, MessageErrorClass, ModelKind, NodeRef, ReportedError,
};
use nervix_primitives::{
    sync::{CancellationToken, atomic::Ordering},
    time::Instant,
};
use tracing::warn;

use super::EmitterConnectorContext;
use crate::{
    metrics::EmitterOpenOutcome,
    runtime::{EmitterRetryKind, EmitterRetryStatus, RuntimeReconnectStatus},
    runtime_ack::AckSet,
};

impl EmitterRecordAcknowledgementServices for AckSet {
    fn acknowledge(&self) {
        self.ack_success();
    }

    fn keep_alive(&self) {
        self.ack_alive();
    }

    fn reject(&self, reason: String) {
        self.no_ack(reason);
    }

    fn is_empty(&self) -> bool {
        AckSet::is_empty(self)
    }
}

impl EmitterConnectorContext {
    #[cfg_attr(
        nervix_lint,
        nervix::context(recurring, reason = "the retained client publishes its own retry")
    )]
    fn record_connector_retry(
        &self,
        reason: String,
        retry_after: Duration,
        kind: EmitterRetryKind,
    ) {
        self.status.fail_connector(
            reason,
            Some(EmitterRetryStatus {
                kind,
                reconnect: RuntimeReconnectStatus {
                    backoff: retry_after,
                    retry_at: Instant::now() + retry_after,
                },
                give_up_at: None,
            }),
        );
    }
}

impl EmitterTransientErrorStatus for EmitterConnectorContext {
    fn record_transient_error(&self, reason: String, retry_after: Duration) {
        self.record_connector_retry(reason, retry_after, EmitterRetryKind::Infrastructure);
    }

    fn record_misconfiguration(
        &self,
        reason: String,
        retry_after: Duration,
    ) -> error_stack::Result<(), HostServiceError> {
        self.record_connector_retry(reason, retry_after, EmitterRetryKind::Misconfigured);
        self.interactions
            .begin_open()
            .finish(EmitterOpenOutcome::Misconfigured);
        Ok(())
    }

    fn clear_transient_error(&self) {
        self.status.clear_connector();
    }
}

impl nervix_connector::EmitterReadiness for EmitterConnectorContext {
    fn mark_ready(&self) {
        self.readiness.store(true, Ordering::Relaxed);
    }

    fn mark_unready(&self) {
        self.readiness.store(false, Ordering::Relaxed);
    }
}

impl EmitterEventReporter for EmitterConnectorContext {
    fn report_error(&self, message: String) {
        self.runtime.events().report_error(format!(
            "emitter error for emitter '{}' in domain '{}': {message}",
            self.emitter.as_str(),
            self.domain.as_str(),
        ));
    }
}

impl EmitterStagingDirectory for EmitterConnectorContext {
    fn staging_directory(&self) -> PathBuf {
        self.runtime.temp_dir().to_path_buf()
    }
}

impl nervix_connector::ConnectorEventProvider for EmitterConnectorContext {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "connector construction borrows its retained interaction children"
        )
    )]
    fn event_counter(
        &self,
        event: nervix_models::ConnectorEvent,
    ) -> error_stack::Result<
        nervix_connector::ConnectorEventCounter,
        nervix_connector::UndeclaredConnectorEvent,
    > {
        self.interactions.event_counter(event)
    }
}

impl nervix_connector::EmitterPayloadObserver for EmitterConnectorContext {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "records native measurements through the retained metric handle"
        )
    )]
    fn record_prepared_payload(&self, measurement: nervix_connector::EmitterPayloadMeasurement) {
        self.interactions.record_payload(
            measurement.source_messages,
            measurement.encoded_bytes,
            measurement.prepared_bytes,
        );
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "records native subdivisions without resolving labels"
        )
    )]
    fn record_payload_subdivisions(&self, subdivisions: u64) {
        self.interactions.record_splits(subdivisions);
    }
}

impl EmitterBoundedExecution for EmitterConnectorContext {
    fn executor(&self) -> Executor {
        self.runtime.executor().clone()
    }

    fn held_buffer_line(&self) -> Option<HeldLine> {
        Some(
            self.runtime
                .executor()
                .held_memory()
                .line(HeldMemoryHolder::Emitters),
        )
    }
}

impl EmitterNameResolution for EmitterConnectorContext {
    fn dns(&self) -> Option<DnsResolver> {
        self.runtime.dns().cloned()
    }
}

impl EmitterOutwardTls for EmitterConnectorContext {
    fn tls_policy(&self) -> OutwardTlsPolicy {
        self.runtime.outward_tls().clone()
    }
}

impl EmitterTaskEnd for EmitterConnectorContext {
    fn cancellation(&self) -> CancellationToken {
        self.task_end.clone()
    }

    fn client_receive_stop(&self) -> nervix_connector::ClientReceiveStop {
        self.client_stop.clone()
    }
}

impl EmitterGeneralErrorHandler for EmitterConnectorContext {
    fn handle_general_error(
        &self,
        acks: &EmitterRecordAcknowledgements,
        class: MessageErrorClass,
        reason: String,
    ) {
        match self.general_error_policy {
            GeneralErrorPolicy::Ignore => acks.acknowledge(),
            GeneralErrorPolicy::Log => {
                let report = format!(
                    "emitter '{}' general error in domain '{}': {}",
                    self.emitter.as_str(),
                    self.domain.as_str(),
                    reason
                );
                self.runtime.events().report_node_error(
                    report.clone(),
                    ReportedError {
                        class,
                        node: NodeRef::new(ModelKind::Emitter, self.emitter.clone()),
                    },
                );
                warn!(
                    domain = self.domain.as_str(),
                    emitter = self.emitter.as_str(),
                    error_class = class.as_str(),
                    reason = %reason,
                    "runtime node handled general error"
                );
                acks.reject(report);
            }
        }
    }
}
